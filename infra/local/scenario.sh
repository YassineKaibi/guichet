#!/usr/bin/env bash
# Failure scenarios of WP-09 on the local VMs (D-138, D-139). Run from the
# repository root on the shared PC:
#   infra/local/scenario.sh worker-kill | worker-cut | zombie | gateway-kill | all
# Each scenario resets the sale, makes worker1 active and worker2 standby, runs
# 5,000 clients through proxy, causes its failure a fixed time after the burst,
# undoes it, then prints the measurements, the log lines that show it and the
# verifier. Exits 0 only when every scenario run passed. Nothing is stored
# (D-078). Whatever happens, the trap undoes the failure and restarts what was
# stopped.
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
ansible_dir="$root/infra/ansible"
ssh_vm() { ssh -F "$here/ssh_config" -o BatchMode=yes -o ConnectTimeout=10 "$@"; }

scenarios=(worker-kill worker-cut zombie gateway-kill)
cert="$HOME/.cache/guichet/proxy.crt"
tunnel_port=15432
deadline_seconds=300          # D-138
cut_table="inet guichet-scenario"
undo_unit=guichet-scenario-undo
dropin_dir=/run/systemd/system/guichet-worker.service.d
dropin="$dropin_dir/zombie.conf"
tx_delay_seconds=60           # zombie only (D-069, D-139)
worker1=10.20.0.41
broker=10.20.0.30
proxy=10.20.0.10

usage() {
  echo "usage: $0 {$(IFS='|'; echo "${scenarios[*]}")|all}" >&2
  exit 2
}
[[ $# -eq 1 ]] || usage
case "$1" in
  all) selected=("${scenarios[@]}") ;;
  worker-kill | worker-cut | zombie | gateway-kill) selected=("$1") ;;
  *) usage ;;
esac

cd "$root" || exit 2
ulimit -n 16384 || { echo "cannot raise the descriptor limit to 16384 (D-111)" >&2; exit 2; }
[[ -f "$cert" ]] || { echo "no copy of the proxy certificate in $cert (run site.yml)" >&2; exit 2; }

work="$(mktemp -d)"
simulator_pid=""
opened_tunnel=""
failures=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1"; failures=$((failures + 1)); }
info() { printf '      %s\n' "$1"; }

# Undo every failure a scenario can leave behind, and start what it stopped.
restore() {
  ssh_vm worker1 "sudo systemctl stop $undo_unit.timer $undo_unit.service 2>/dev/null
    sudo systemctl reset-failed $undo_unit.timer $undo_unit.service 2>/dev/null
    sudo nft delete table $cut_table 2>/dev/null
    if [ -e $dropin ]; then
      sudo rm -f $dropin && sudo systemctl daemon-reload && sudo systemctl restart guichet-worker
    fi
    sudo systemctl start guichet-worker" >/dev/null 2>&1
  ssh_vm worker2 "sudo systemctl start guichet-worker" >/dev/null 2>&1
  ssh_vm app1 "sudo systemctl start guichet-gateway" >/dev/null 2>&1
}

cleanup() {
  [[ -n "$simulator_pid" ]] && kill "$simulator_pid" 2>/dev/null
  restore
  [[ -n "$opened_tunnel" ]] && pkill -f "ssh .* -L $tunnel_port:127.0.0.1:5432 base" 2>/dev/null
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# The verifier reads base through an SSH tunnel with the read-only role (D-065).
database_url() {
  local password
  password="$(cd "$ansible_dir" && ansible-vault view inventory/local/group_vars/all/vault.yml |
    awk -F': *' '$1 == "vault_postgres_gateway_password" {print $2}' | tr -d "\"'")"
  [[ -n "$password" ]] || return 1
  password="$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$password")"
  echo "postgresql://guichet_gateway:$password@127.0.0.1:$tunnel_port/guichet"
}

open_tunnel() {
  (exec 3<>"/dev/tcp/127.0.0.1/$tunnel_port") 2>/dev/null && return 0
  ssh -F "$here/ssh_config" -o BatchMode=yes -o ExitOnForwardFailure=yes \
    -f -N -L "$tunnel_port:127.0.0.1:5432" base || return 1
  opened_tunnel=yes
}

# Consumers of purchases as the broker sees them, sorted: "single_active waiting ".
consumers() {
  ssh_vm broker "sudo rabbitmqctl --quiet list_consumers -p / queue_name activity_status" |
    awk '$1 == "purchases" {print $2}' | sort | tr '\n' ' '
}

wait_consumers() {
  local seen=""
  for _ in $(seq 60); do
    seen="$(consumers)"
    [[ "$seen" == "$1" ]] && return 0
    sleep 1
  done
  echo "consumers of purchases: '$seen', expected '$1'" >&2
  return 1
}

wait_gateways() {
  local vm address
  for vm in app1 app2; do
    [[ "$vm" == app1 ]] && address=10.20.0.21 || address=10.20.0.22
    for _ in $(seq 60); do
      ssh_vm "$vm" "curl -s -o /dev/null --max-time 2 http://$address:8000/stock" && continue 2
      sleep 1
    done
    echo "gateway of $vm not answering" >&2
    return 1
  done
}

# worker1 active, worker2 standby: the first consumer registered is active (INV-4).
arrange_workers() {
  ssh_vm worker2 "sudo systemctl stop guichet-worker" || return 1
  ssh_vm worker1 "sudo systemctl restart guichet-worker" || return 1
  wait_consumers "single_active " || return 1
  ssh_vm worker2 "sudo systemctl start guichet-worker" || return 1
  wait_consumers "single_active waiting " || return 1
}

# Drop traffic on worker1 in its own nftables table, before the base rules.
# $1 is "all" (whole VM cut, SSH with proxy kept) or "broker" (zombie).
# Prints worker1's clock once the rules are in place. A transient timer deletes
# the table after 150 s if nothing else does (D-139).
cut_worker1() {
  local rules out_rules
  if [[ "$1" == all ]]; then
    rules="iif lo accept
      ip saddr $proxy tcp dport 2222 accept
      drop"
    out_rules="oif lo accept
      ip daddr $proxy tcp sport 2222 accept
      drop"
  else
    rules="ip saddr $broker drop"
    out_rules="ip daddr $broker drop"
  fi
  ssh_vm worker1 "sudo systemd-run --quiet --unit=$undo_unit --on-active=150s /usr/sbin/nft delete table $cut_table &&
    sudo nft -f - && date +%s.%N" <<EOF
table $cut_table {
  chain input {
    type filter hook input priority -10; policy accept;
    $rules
  }
  chain output {
    type filter hook output priority -10; policy accept;
    $out_rules
  }
}
EOF
}

uncut_worker1() {
  ssh_vm worker1 "sudo nft delete table $cut_table; sudo systemctl stop $undo_unit.timer 2>/dev/null; true"
}

# Epoch of the first journal line of the worker on $1 matching $2, since $3.
first_line_at() {
  ssh_vm "$1" "sudo journalctl -u guichet-worker -o short-unix --no-pager --since @${3%.*}" |
    grep -m1 -- "$2" | awk '{print $1}'
}

# Output captured first: grep -q under pipefail would fail on ssh's SIGPIPE.
worker_journal() { ssh_vm "$1" "sudo journalctl -u guichet-worker --no-pager --since @${2%.*}"; }

seconds_between() { awk -v a="$1" -v b="$2" 'BEGIN {printf "%.2f", b - a}'; }

show_failure() {
  [[ -n "$t_fail" ]] &&
    info "failure at $(date -u -d "@$t_fail" '+%H:%M:%S.%3N UTC'), $(seconds_between "$t_burst" "$t_fail") s after the burst"
}

run_scenario() {
  local name="$1" log="$work/$1.log" started t_burst t_fail="" rc line
  echo
  echo "======== Scenario $name ($(date -u '+%Y-%m-%d %H:%M:%S UTC'))"
  restore

  echo "== Reset the sale, worker1 active, worker2 standby (D-130, D-138)"
  (cd "$ansible_dir" && ansible-playbook reset.yml >"$work/reset.out" 2>&1) ||
    { tail -20 "$work/reset.out"; fail "$name: reset.yml failed"; return; }
  if [[ "$name" == zombie ]]; then
    ssh_vm worker1 "sudo mkdir -p $dropin_dir && printf '[Service]\nEnvironment=GUICHET_TX_DELAY_SECONDS=$tx_delay_seconds\n' |
      sudo tee $dropin >/dev/null && sudo systemctl daemon-reload" ||
      { fail "$name: drop-in not written"; return; }
    info "drop-in $dropin on worker1: GUICHET_TX_DELAY_SECONDS=$tx_delay_seconds (D-069)"
  fi
  arrange_workers || { fail "$name: workers not arranged"; return; }
  wait_gateways || { fail "$name: gateways not ready"; return; }
  info "consumers of purchases: $(consumers)(worker1 active)"
  started="$(ssh_vm worker1 'date +%s.%N')"
  if [[ "$name" == zombie ]]; then
    line="$(ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager --since @${started%.*} -n 200" | grep -m1 'zombie worker scenario only')"
    [[ -z "$line" ]] && line="$(ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager -n 50" | grep 'zombie worker scenario only' | tail -1)"
    info "worker1: ${line:-no delay warning found}"
  fi

  echo "== 5,000 clients through proxy, deadline $deadline_seconds s (D-138)"
  SSL_CERT_FILE="$cert" GUICHET_DATABASE_URL="$url" \
    uv run guichet-simulator --gateway "wss://$proxy/ws" --deadline-seconds "$deadline_seconds" \
    >"$log" 2>&1 &
  simulator_pid=$!
  for _ in $(seq 600); do
    grep -q 'burst:' "$log" && break
    kill -0 "$simulator_pid" 2>/dev/null || break
    sleep 0.1
  done
  if ! grep -q 'burst:' "$log"; then
    tail -20 "$log"; fail "$name: the simulator never reached its burst"; return
  fi
  t_burst="$(date +%s.%N)"
  info "burst at $(date -u -d "@$t_burst" '+%H:%M:%S.%3N UTC')"

  case "$name" in
    worker-kill)
      sleep 1
      echo "== Kill the active worker: SIGKILL to guichet-worker on worker1 (D-139)"
      t_fail="$(ssh_vm worker1 "sudo systemctl kill --signal=SIGKILL guichet-worker && date +%s.%N")"
      show_failure
      ;;
    worker-cut)
      sleep 1
      echo "== Cut worker1 from the network for 30 s (nftables, SSH with proxy kept, D-139)"
      t_fail="$(cut_worker1 all)"
      show_failure
      sleep 30
      uncut_worker1 && info "network of worker1 restored after 30 s"
      ;;
    zombie)
      sleep 1
      echo "== Cut worker1 from broker only, while it holds a purchase in its $tx_delay_seconds s delay (D-139)"
      t_fail="$(cut_worker1 broker)"
      show_failure
      sleep 75
      uncut_worker1 && info "link to broker restored after 75 s"
      ssh_vm worker1 "sudo rm -f $dropin && sudo systemctl daemon-reload && sudo systemctl restart guichet-worker" &&
        info "drop-in removed, worker1 restarted without delay (standby)"
      ;;
    gateway-kill)
      sleep 5
      echo "== Kill the gateway of app1 while its clients wait: SIGKILL to guichet-gateway (D-139)"
      t_fail="$(ssh_vm app1 "sudo systemctl kill --signal=SIGKILL guichet-gateway && date +%s.%N")"
      show_failure
      ;;
  esac
  [[ -n "$t_fail" ]] || fail "$name: the failure could not be caused"

  wait "$simulator_pid"
  rc=$?
  simulator_pid=""

  echo "== Simulator report"
  sed -n '/^guichet run report$/,$p' "$log" | sed 's/^/      /'
  if [[ "$rc" -eq 0 ]]; then pass "$name: verifier passed"; else fail "$name: verifier exit code $rc"; fi
  [[ -n "$t_fail" ]] || return

  echo "== What the logs show"
  case "$name" in
    worker-kill | worker-cut)
      local received committed
      received="$(first_line_at worker2 'purchase received' "$t_fail")"
      committed="$(first_line_at worker2 'order committed\|order already decided' "$t_fail")"
      ssh_vm worker2 "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" |
        grep -m2 'purchase received\|order committed\|order already decided' | sed 's/^/      worker2: /'
      if [[ -n "$received" ]]; then
        pass "failover: worker2 received its first purchase $(seconds_between "$t_fail" "$received") s after the failure"
        [[ -n "$committed" ]] && info "and decided it $(seconds_between "$t_fail" "$committed") s after the failure"
      else
        fail "worker2 never received a purchase after the failure"
      fi
      if [[ "$name" == worker-kill ]]; then
        ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" |
          grep -m2 'status=9/KILL\|Scheduled restart' | sed 's/^/      worker1: /'
        line="$(ssh_vm worker2 "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" | grep -m1 'purchase received')"
        if [[ "$line" == *"redelivered=True"* ]]; then
          pass "the purchase worker1 held was redelivered to worker2 (INV-3)"
        else
          info "the first purchase on worker2 was not a redelivery (worker1 was between two purchases)"
        fi
      else
        ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" |
          grep -m3 'broker connection lost\|connected to the broker\|database unreachable' | sed 's/^/      worker1: /'
      fi
      ;;
    zombie)
      local zombie_line order_id journal
      zombie_line="$(ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager --since @${started%.*}" | grep -m1 'order already decided')"
      order_id="$(grep -o 'order_id=[0-9a-f-]*' <<<"$zombie_line" | head -1 | cut -d= -f2)"
      ssh_vm worker1 "sudo journalctl -u guichet-worker --no-pager --since @${started%.*}" |
        grep -m4 'purchase received\|order already decided\|broker connection lost after the commit' | sed 's/^/      worker1: /'
      if [[ -n "$order_id" ]]; then
        ssh_vm worker2 "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" |
          grep -m2 "order_id=$order_id" | sed 's/^/      worker2: /'
        journal="$(worker_journal worker2 "$t_fail")"
        if [[ "$journal" == *"order committed: order_id=$order_id"* ]]; then
          pass "zombie: worker2 committed $order_id first; worker1's insert of it failed on the unique order id and rolled back (INV-1, INV-2)"
        else
          fail "zombie: worker2 did not commit $order_id"
        fi
      else
        fail "zombie: worker1 logged no failed insert (its transaction ended before worker2 committed)"
      fi
      received="$(first_line_at worker2 'purchase received' "$t_fail")"
      [[ -n "$received" ]] && info "worker2 took over $(seconds_between "$t_fail" "$received") s after the cut"
      ;;
    gateway-kill)
      local reconnections returned
      reconnections="$(awk '/^  reconnections/ {print $2}' "$log")"
      returned=0
      for vm in worker1 worker2; do
        n="$(ssh_vm "$vm" "sudo journalctl -u guichet-worker --no-pager --since @${t_fail%.*}" | grep -c 'reply queue replies.app1 does not exist')"
        returned=$((returned + n))
      done
      ssh_vm app1 "sudo journalctl -u guichet-gateway --no-pager --since @${t_fail%.*}" |
        grep -m2 'status=9/KILL\|Scheduled restart' | sed 's/^/      app1: /'
      info "outcomes returned by the broker while replies.app1 did not exist: $returned"
      if [[ "${reconnections:-0}" -gt 0 ]]; then
        pass "the clients of app1 reconnected through proxy ($reconnections reconnections) and got their outcome (D-010, D-102)"
      else
        fail "no reconnection seen"
      fi
      ;;
  esac
}

url="$(database_url)" || { echo "cannot read the gateway database password from the vault" >&2; exit 2; }
open_tunnel || { echo "cannot open the tunnel to base on $tunnel_port" >&2; exit 2; }

for name in "${selected[@]}"; do
  run_scenario "$name"
done
restore

echo
if [[ "$failures" -eq 0 ]]; then echo "All scenarios passed: ${selected[*]}"; else echo "$failures check(s) failed"; exit 1; fi
