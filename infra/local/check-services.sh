#!/usr/bin/env bash
# Check the services of WP-07 on the 7 local VMs (D-131). Prints each check;
# exits 1 if one fails. Run from the repository root: infra/local/check-services.sh
set -uo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
ssh_vm() { ssh -F "$here/ssh_config" -o BatchMode=yes -o ConnectTimeout=10 "$@"; }

failures=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1"; failures=$((failures + 1)); }

echo "== Services active and enabled (D-024, D-129)"
for pair in broker:rabbitmq-server base:postgresql@17-main \
  app1:guichet-gateway app2:guichet-gateway \
  worker1:guichet-worker worker2:guichet-worker; do
  vm="${pair%%:*}" unit="${pair#*:}"
  state="$(ssh_vm "$vm" "systemctl is-active $unit; systemctl is-enabled $unit" | tr '\n' ' ')"
  if [[ "$state" == "active enabled " ]]; then pass "$vm $unit: $state"; else fail "$vm $unit: $state"; fi
done

echo "== One uvicorn process per gateway VM (INV-6)"
for vm in app1 app2; do
  count="$(ssh_vm "$vm" "pgrep -c -u guichet-gateway")"
  if [[ "$count" == "1" ]]; then pass "$vm: $count process"; else fail "$vm: $count processes"; fi
done

echo "== RabbitMQ: one account per role, no guest (D-015, D-123)"
users="$(ssh_vm broker "sudo rabbitmqctl --quiet list_users" | tail -n +2 | sort | tr '\n' ';')"
echo "$users" | tr ';' '\n' | sed '/^$/d; s/^/      /'
if [[ "$users" == "admin	[administrator];gateway	[];worker	[];" ]]; then
  pass "accounts admin, gateway, worker"
else
  fail "unexpected accounts"
fi

echo "== Purchase queue: one active and one waiting consumer (INV-4)"
consumers="$(ssh_vm broker "sudo rabbitmqctl --quiet list_consumers -p / queue_name activity_status" | awk '$1 == "purchases" {print $2}' | sort | tr '\n' ' ')"
if [[ "$consumers" == "single_active waiting " ]]; then pass "purchases: $consumers"; else fail "purchases: $consumers"; fi

echo "== Gateway role refused on writes, worker role refused from app1 (INV-9, D-064)"
# Runs on app1 with the gateway's own settings, read from its environment file.
ssh_vm app1 "sudo bash -c 'set -a; . /etc/guichet/gateway.env; exec /opt/guichet/venv/bin/python -'" <<'PY'
import asyncio, os
import asyncpg

WRITES = {
    "INSERT": "INSERT INTO orders (order_id, result) VALUES (gen_random_uuid(), 'confirmed')",
    "UPDATE": "UPDATE stock SET remaining = remaining - 1",
    "DELETE": "DELETE FROM orders",
}

async def main() -> int:
    failed = 0
    connection = await asyncpg.connect(os.environ["GUICHET_DATABASE_URL"])
    try:
        await connection.execute(WRITES["INSERT"])
        print("FAIL  INSERT accepted in a default session")
        failed += 1
    except asyncpg.ReadOnlySQLTransactionError as error:
        print(f"PASS  INSERT in a default session refused: {error}")
    for name, statement in WRITES.items():
        # Turn the read-only session off, so the refusal comes from the grants.
        try:
            async with connection.transaction(readonly=False):
                await connection.execute("SET TRANSACTION READ WRITE")
                await connection.execute(statement)
            print(f"FAIL  {name} accepted")
            failed += 1
        except asyncpg.InsufficientPrivilegeError as error:
            print(f"PASS  {name} with a read-write transaction refused: {error}")
    await connection.close()
    try:
        await asyncpg.connect(
            "postgresql://guichet_worker:not-the-password@10.20.0.50:5432/guichet"
        )
        print("FAIL  worker role accepted from app1")
        failed += 1
    except asyncpg.InvalidAuthorizationSpecificationError as error:
        print(f"PASS  worker role from app1 refused: {error}")
    return failed

raise SystemExit(asyncio.run(main()))
PY
[[ $? -eq 0 ]] || fail "database checks"

echo
if [[ "$failures" -eq 0 ]]; then echo "All checks passed"; else echo "$failures check(s) failed"; exit 1; fi
