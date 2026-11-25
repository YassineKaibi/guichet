#!/usr/bin/env bash
# Check the SSH policy and the firewall of the 7 local VMs (INV-7, INV-8, D-120).
#
#   infra/local/check.sh
#
# On Azure (WP-10, D-147), infra/azure/azure.sh check runs it with
# GUICHET_SSH_CONFIG=infra/azure/ssh_config and GUICHET_PROXY_ADDRESS set to
# the public name: from outside only proxy has an address to scan, and
# proxy's SSH policy is read with sshd -T (Fail2ban does not exempt the PC).
#
# 1. On each VM: key login as ops through proxy accepted, root refused,
#    password refused (the server offers only publickey).
# 2. Port scan from the host (nmap) and from each VM (bash /dev/tcp, so no
#    extra package on the VMs), compared with the D-027 matrix. A port is
#    "reachable" when it answers or refuses (open or closed), "blocked" when
#    the probe times out (dropped by nftables). Nothing is stored (D-078).
# Exit code 0 when every check holds.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SSH=(ssh -F "${GUICHET_SSH_CONFIG:-$HERE/ssh_config}" -o BatchMode=yes -o ConnectTimeout=10)
PORTS=(22 80 443 2222 5432 5672 8000 15672)
NAMES=(proxy app1 app2 broker worker1 worker2 base)
declare -A ADDR=(
  [proxy]=10.20.0.10 [app1]=10.20.0.21 [app2]=10.20.0.22 [broker]=10.20.0.30
  [worker1]=10.20.0.41 [worker2]=10.20.0.42 [base]=10.20.0.50
)
# Expected reachable ports, "target:source", from D-027. "host" is outside.
declare -A EXPECT=(
  [proxy:*]="80 443 2222"
  [app1:proxy]="2222 8000" [app2:proxy]="2222 8000"
  [broker:proxy]="2222"
  [broker:app1]="5672" [broker:app2]="5672" [broker:worker1]="5672" [broker:worker2]="5672"
  [worker1:proxy]="2222" [worker2:proxy]="2222"
  [base:proxy]="2222"
  [base:worker1]="5432" [base:worker2]="5432" [base:app1]="5432" [base:app2]="5432"
)
failures=0

expected() { # target source
  if [[ "$1" == proxy ]]; then echo "${EXPECT[proxy:*]}"; else echo "${EXPECT[$1:$2]:-}"; fi
}

report() { # source target reachable-ports
  local want
  want="$(expected "$2" "$1")"
  if [[ "$3" == "$want" ]]; then
    printf '  %-8s -> %-8s %-14s ok\n' "$1" "$2" "${3:--}"
  else
    printf '  %-8s -> %-8s %-14s EXPECTED %s\n' "$1" "$2" "${3:--}" "${want:--}"
    failures=$((failures + 1))
  fi
}

echo "SSH policy"
for vm in "${NAMES[@]}"; do
  key=refused root=accepted password=accepted
  "${SSH[@]}" "$vm" true 2>/dev/null && key=accepted
  # On Azure the PC is not exempted from Fail2ban on proxy (D-151): refused
  # logins would ban it. proxy's policy is read from sshd itself instead.
  if [[ "$vm" == proxy && -n "${GUICHET_PROXY_ADDRESS:-}" ]]; then
    eff="$("${SSH[@]}" proxy 'sudo sshd -T' 2>/dev/null)"
    grep -qx 'permitrootlogin no' <<<"$eff" && root=refused
    grep -qx 'passwordauthentication no' <<<"$eff" \
      && grep -qx 'kbdinteractiveauthentication no' <<<"$eff" && password=refused
    status=ok
    [[ "$key/$root/$password" == accepted/refused/refused ]] || { status=FAILED; failures=$((failures + 1)); }
    printf '  %-8s key login as ops: %-8s root: %-8s password: %-8s %s (sshd -T)\n' "$vm" "$key" "$root" "$password" "$status"
    continue
  fi
  if ! out="$("${SSH[@]}" -o User=root "$vm" true 2>&1)" \
    && [[ "$out" == *"Permission denied (publickey)"* ]]; then
    root=refused
  fi
  if ! out="$("${SSH[@]}" -o PubkeyAuthentication=no \
    -o PreferredAuthentications=password,keyboard-interactive "$vm" true 2>&1)" \
    && [[ "$out" == *"Permission denied (publickey)"* ]]; then
    password=refused
  fi
  status=ok
  [[ "$key/$root/$password" == accepted/refused/refused ]] || { status=FAILED; failures=$((failures + 1)); }
  printf '  %-8s key login as ops: %-8s root: %-8s password: %-8s %s\n' "$vm" "$key" "$root" "$password" "$status"
done

# Outside targets: the 7 addresses locally, only proxy's public one on Azure.
OUTSIDE=("${NAMES[@]}")
declare -A OUT_ADDR=()
for vm in "${NAMES[@]}"; do OUT_ADDR[$vm]="${ADDR[$vm]}"; done
if [[ -n "${GUICHET_PROXY_ADDRESS:-}" ]]; then
  OUTSIDE=(proxy)
  OUT_ADDR=([proxy]="$(getent ahostsv4 "$GUICHET_PROXY_ADDRESS" | awk 'NR == 1 {print $1}')")
fi

echo "Port scan from the host (outside), ports ${PORTS[*]}"
ports_csv="$(IFS=,; echo "${PORTS[*]}")"
scan="$(nmap -Pn -n --max-retries 1 --host-timeout 60s -p "$ports_csv" -oG - "${OUT_ADDR[@]}" 2>/dev/null)"
for vm in "${OUTSIDE[@]}"; do
  line="$(grep "Host: ${OUT_ADDR[$vm]} " <<<"$scan" | grep Ports:)"
  reachable="$(grep -oE '[0-9]+/(open|closed)/' <<<"$line" | cut -d/ -f1 | sort -n | xargs)"
  report host "$vm" "$reachable"
done

probe_script='
for target in $TARGETS; do
  for port in $PORTS; do
    ( timeout 3 bash -c "</dev/tcp/$target/$port" 2>/dev/null; rc=$?
      [ $rc -ne 124 ] && echo "$target $port" ) &
  done
done
wait'
echo "Port scan from each VM"
for src in "${NAMES[@]}"; do
  targets=""
  for dst in "${NAMES[@]}"; do [[ "$dst" != "$src" ]] && targets+="${ADDR[$dst]} "; done
  found="$("${SSH[@]}" "$src" "TARGETS='$targets' PORTS='${PORTS[*]}' bash -c '$probe_script'" 2>/dev/null)"
  for dst in "${NAMES[@]}"; do
    [[ "$dst" == "$src" ]] && continue
    reachable="$(awk -v a="${ADDR[$dst]}" '$1 == a {print $2}' <<<"$found" | sort -n | xargs)"
    report "$src" "$dst" "$reachable"
  done
done

if ((failures)); then
  echo "FAILED: $failures check(s)"
  exit 1
fi
echo "PASSED: SSH policy and D-027 matrix hold on the 7 VMs"
