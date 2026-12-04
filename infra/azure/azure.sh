#!/usr/bin/env bash
# The Azure environment of guichet (WP-10, D-144 to D-147). Run from anywhere:
#
#   infra/azure/azure.sh up          terraform apply, wait for SSH, configure
#   infra/azure/azure.sh configure   Ansible site.yml on the Azure inventory
#                                    (extra arguments go to ansible-playbook,
#                                    e.g. -e guichet_letsencrypt_staging=true)
#   infra/azure/azure.sh check       scan from outside, certificate, stock page,
#                                    SSH policy and D-027 matrix, Fail2ban status
#   infra/azure/azure.sh unban       lift the sshd bans of addresses that also
#                                    logged in with the team key (the operator)
#   infra/azure/azure.sh down        save /etc/letsencrypt, terraform destroy,
#                                    list what is left
#
# Needs az login on the shared PC (D-053), terraform, ansible-core, nmap.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TF_DIR="$ROOT/infra/terraform"
SSH_CONFIG="$HERE/ssh_config"
PUBLIC_NAME="guichet-isimm.norwayeast.cloudapp.azure.com"
KNOWN_HOSTS="$HOME/.ssh/guichet_azure_known_hosts"
LE_BACKUP="$HOME/.config/guichet/letsencrypt.tar.gz"
NAMES=(proxy app1 app2 broker worker1 worker2 base)

ssh_vm() { ssh -F "$SSH_CONFIG" -o BatchMode=yes -o ConnectTimeout=10 "$@"; }

terraform_env() {
  ARM_SUBSCRIPTION_ID="$(az account show --query id -o tsv)"
  export ARM_SUBSCRIPTION_ID
}

wait_for_ssh() {
  local vm deadline
  for vm in "${NAMES[@]}"; do
    deadline=$((SECONDS + 600))
    until ssh_vm "$vm" 'cloud-init status --wait >/dev/null; true' 2>/dev/null; do
      ((SECONDS < deadline)) || { echo "no SSH on $vm after 10 minutes" >&2; exit 1; }
      sleep 10
    done
    echo "  $vm: SSH on 2222, cloud-init done"
  done
}

configure() {
  # Exempted address: 127.0.0.1 unless GUICHET_SIMULATOR_ADDRESS is set (D-151).
  echo "Exempted address: ${GUICHET_SIMULATOR_ADDRESS:-127.0.0.1}"
  cd "$ROOT/infra/ansible"
  ansible-playbook -i inventory/azure/hosts.yml site.yml "$@"
}

case "${1:-}" in
  up)
    terraform_env
    terraform -chdir="$TF_DIR" init -input=false
    terraform -chdir="$TF_DIR" apply -input=false -auto-approve
    echo "Waiting for the 7 VMs"
    wait_for_ssh
    configure
    ;;
  configure)
    shift
    configure "$@"
    ;;
  check)
    failures=0
    # The refused root and password logins below count as 2 sshd failures
    # from the PC; a second run within 10 minutes gets it banned (D-151).
    echo "== SSH policy and D-027 matrix (INV-7, INV-8)"
    GUICHET_SSH_CONFIG="$SSH_CONFIG" GUICHET_PROXY_ADDRESS="$PUBLIC_NAME" \
      "$ROOT/infra/local/check.sh" || failures=$((failures + 1))
    echo "== Certificate served on $PUBLIC_NAME:443"
    openssl s_client -connect "$PUBLIC_NAME:443" -servername "$PUBLIC_NAME" \
      -verify_return_error </dev/null 2>/dev/null \
      | openssl x509 -noout -subject -issuer -dates || failures=$((failures + 1))
    echo "== Stock page and stock, verified with the system trust store"
    curl -sS -o /dev/null -w '  / %{http_code}\n' "https://$PUBLIC_NAME/" || failures=$((failures + 1))
    curl -sS -w '\n' "https://$PUBLIC_NAME/stock" || failures=$((failures + 1))
    curl -sS -o /dev/null -w '  http:// %{http_code} -> %{redirect_url}\n' "http://$PUBLIC_NAME/"
    echo "== Fail2ban on proxy"
    ssh_vm proxy 'sudo fail2ban-client status sshd; sudo fail2ban-client status nginx-limit-req'
    if ((failures)); then echo "FAILED: $failures check(s)"; exit 1; fi
    echo "PASSED: Azure checks"
    ;;
  unban)
    # Through Azure, not SSH, which the ban may cut (D-151). Bans of other
    # addresses, the real attacks, stay.
    az vm run-command invoke -g guichet-azure -n guichet-proxy --command-id RunShellScript \
      --query "value[0].message" -o tsv --scripts '
        for ip in $(fail2ban-client get sshd banip); do
          if journalctl -u ssh --since -1day | grep -q "Accepted publickey for ops from $ip "; then
            fail2ban-client set sshd unbanip "$ip" >/dev/null && echo "unbanned $ip"
          fi
        done
        fail2ban-client status sshd | tail -3'
    ;;
  down)
    terraform_env
    # The certificate outlives the VMs (D-041, R-13). The archive holds the
    # private key: it stays outside the repository, readable by the owner only.
    if ssh_vm proxy 'sudo test -d /etc/letsencrypt/live' 2>/dev/null; then
      (umask 077 && ssh_vm proxy 'sudo tar czf - -C /etc letsencrypt' >"$LE_BACKUP.tmp")
      mv "$LE_BACKUP.tmp" "$LE_BACKUP"
      echo "Saved /etc/letsencrypt to $LE_BACKUP"
    fi
    terraform -chdir="$TF_DIR" destroy -input=false -auto-approve
    rm -f "$KNOWN_HOSTS"
    echo "== Resource groups left"
    az group list --query "[].name" -o tsv
    echo "== Resources tagged project=guichet left"
    az resource list --tag project=guichet --query "[].id" -o tsv
    ;;
  *)
    sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
    ;;
esac
