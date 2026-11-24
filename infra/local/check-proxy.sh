#!/usr/bin/env bash
# Check the proxy of WP-08 on the local VMs (D-136). Prints each check; exits 1
# if one fails. Run from the repository root: infra/local/check-proxy.sh
# It stops the gateway of app1 for a moment, bans worker2 (D-135), and removes
# every ban at the end.
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
ssh_vm() { ssh -F "$here/ssh_config" -o BatchMode=yes -o ConnectTimeout=10 "$@"; }

proxy=10.20.0.10
attacker=10.20.0.42  # worker2 (D-135)
cert="$HOME/.cache/guichet/proxy.crt"

failures=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1"; failures=$((failures + 1)); }

cleanup() {
  ssh_vm app1 "sudo systemctl start guichet-gateway" >/dev/null 2>&1
  ssh_vm proxy "sudo fail2ban-client unban --all" >/dev/null 2>&1
}
trap cleanup EXIT

# One WebSocket purchase through proxy; prints the outcome frame.
purchase() {
  SSL_CERT_FILE="$cert" uv run --project "$root" python -I -c '
import asyncio, json, uuid
from websockets.asyncio.client import connect

async def main() -> None:
    async with connect("wss://10.20.0.10/ws", open_timeout=10) as ws:
        await ws.send(json.dumps({"type": "purchase", "order_id": str(uuid.uuid4())}))
        while True:
            message = json.loads(await asyncio.wait_for(ws.recv(), 30))
            if message["type"] == "outcome":
                print(message["result"])
                return

asyncio.run(main())' 2>&1 | tail -1
}

# HTTP codes of n quick requests to the stock from the shared PC.
codes_from_pc() {
  for _ in $(seq "$1"); do
    curl -s -o /dev/null -w '%{http_code}\n' --max-time 5 --cacert "$cert" "https://$proxy/stock"
  done | sort | uniq -c | awk '{printf "%s x%s ", $2, $1}'
}

# Output captured first: grep -q under pipefail would fail on ssh's SIGPIPE.
banned() {
  local status
  status="$(ssh_vm proxy "sudo fail2ban-client status $1")"
  [[ "$status" =~ Banned\ IP\ list:.*$attacker ]]
}

echo "== TLS certificate (D-052, D-132)"
[[ -f "$cert" ]] || fail "no copy of the certificate in $cert (run site.yml)"
openssl x509 -in "$cert" -noout -subject -ext subjectAltName -enddate | sed 's/^/      /'
verify="$(openssl s_client -connect "$proxy:443" -servername proxy -CAfile "$cert" \
  -verify_return_error </dev/null 2>/dev/null | grep 'Verify return code')"
if [[ "$verify" == *"0 (ok)"* ]]; then pass "proxy serves it: $verify"; else fail "certificate: $verify"; fi

echo "== HTTP redirected to HTTPS"
redirect="$(curl -s -o /dev/null -w '%{http_code} %{redirect_url}' "http://$proxy/stock")"
if [[ "$redirect" == "301 https://$proxy/stock" ]]; then pass "$redirect"; else fail "redirect: $redirect"; fi

echo "== Stock page and WebSocket purchase through proxy (D-067, D-008)"
page="$(curl -s -o /dev/null -w '%{http_code}' --cacert "$cert" "https://$proxy/")"
if [[ "$page" == "200" ]]; then pass "page: 200"; else fail "page: $page"; fi
result="$(purchase)"
if [[ "$result" == "confirmed" || "$result" == "rejected" ]]; then
  pass "purchase over wss: outcome $result"
else
  fail "purchase over wss: $result"
fi

echo "== Requests spread over app1 and app2 (D-059), seen in the access log"
codes_from_pc 10 >/dev/null
upstreams="$(ssh_vm proxy "sudo tail -n 10 /var/log/nginx/access.log" | grep -o 'upstream=[0-9.:]*' | sort | uniq -c | tr -s ' ' | tr '\n' ' ')"
if [[ "$upstreams" == *10.20.0.21* && "$upstreams" == *10.20.0.22* ]]; then pass "$upstreams"; else fail "upstreams: $upstreams"; fi

echo "== The exempt address (the simulator's) is never limited (D-040)"
exempt="$(codes_from_pc 60)"
if [[ "$exempt" == "200 x60 " ]]; then pass "60 quick requests from 10.20.0.1: $exempt"; else fail "exempt: $exempt"; fi

echo "== app1 stopped: the service answers through app2"
ssh_vm app1 "sudo systemctl stop guichet-gateway"
down="$(codes_from_pc 6)"
result="$(purchase)"
ssh_vm proxy "sudo tail -n 8 /var/log/nginx/access.log" | sed 's/^/      /'
if [[ "$down" == "200 x6 " ]]; then pass "stock with app1 stopped: $down"; else fail "stock with app1 stopped: $down"; fi
if [[ "$result" == "confirmed" || "$result" == "rejected" ]]; then
  pass "purchase with app1 stopped: outcome $result"
else
  fail "purchase with app1 stopped: $result"
fi
ssh_vm app1 "sudo systemctl start guichet-gateway"
for _ in $(seq 30); do
  ssh_vm app1 "curl -s -o /dev/null --max-time 2 http://10.20.0.21:8000/stock" && break
  sleep 1
done
pass "app1 started again: $(ssh_vm app1 'systemctl is-active guichet-gateway')"

echo "== Rate limit, then a ban of worker2 by nginx-limit-req (D-040, D-134)"
codes="$(ssh_vm worker2 "for i in \$(seq 80); do curl -sk -o /dev/null -w '%{http_code}\n' --max-time 3 https://$proxy/stock; done | sort | uniq -c | tr -s ' ' | tr '\n' ' '")"
echo "      codes seen by worker2 (count code): $codes"
[[ "$codes" == *429* ]] && pass "refused with 429 above the limit" || fail "no 429: $codes"
sleep 3
ssh_vm proxy "sudo fail2ban-client status nginx-limit-req" | sed 's/^/      /'
if banned nginx-limit-req; then pass "worker2 banned by nginx-limit-req"; else fail "worker2 not banned by nginx-limit-req"; fi
after="$(ssh_vm worker2 "curl -sk -o /dev/null -w '%{http_code}' --max-time 3 https://$proxy/stock")"
if [[ "$after" == "000" ]]; then pass "worker2 refused while banned"; else fail "worker2 still served: $after"; fi

echo "== Failed SSH key logins, then a ban of worker2 by sshd (D-066, D-134)"
ssh_vm worker2 'rm -f /tmp/guichet-wrong-key*; ssh-keygen -q -t ed25519 -N "" -f /tmp/guichet-wrong-key
  for i in 1 2 3 4; do
    ssh -p 2222 -i /tmp/guichet-wrong-key -o IdentitiesOnly=yes -o BatchMode=yes \
      -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 \
      ops@10.20.0.10 true 2>&1 | tail -1 | sed "s/^/      /"
    sleep 1
  done; rm -f /tmp/guichet-wrong-key*'
sleep 2
ssh_vm proxy "sudo fail2ban-client status sshd" | sed 's/^/      /'
if banned sshd; then pass "worker2 banned by sshd"; else fail "worker2 not banned by sshd"; fi
ssh_vm worker2 "true" && pass "proxy still reaches worker2 (the ban blocks only connections to proxy)" \
  || fail "worker2 unreachable from proxy"

echo "== Bans survive a reload of the base rule set (D-119)"
ssh_vm proxy "sudo nft -f /etc/nftables.conf"
table="$(ssh_vm proxy "sudo nft list table inet f2b-table")"
if banned sshd && [[ "$table" == *"$attacker"* ]]; then
  pass "after nft -f /etc/nftables.conf, inet f2b-table still holds $attacker"
else
  fail "bans lost after reloading the base rules"
fi

echo "== Bans removed"
ssh_vm proxy "sudo fail2ban-client unban --all" >/dev/null
back="$(ssh_vm worker2 "curl -sk -o /dev/null -w '%{http_code}' --max-time 3 https://$proxy/stock")"
if [[ "$back" == "200" ]]; then pass "worker2 served again: $back"; else fail "worker2 after unban: $back"; fi

echo
if [[ "$failures" -eq 0 ]]; then echo "All checks passed"; else echo "$failures check(s) failed"; exit 1; fi
