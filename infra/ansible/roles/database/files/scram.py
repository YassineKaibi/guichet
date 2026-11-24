"""SCRAM-SHA-256 verifiers for PostgreSQL role passwords (D-126).

Run on base by Ansible, the password on standard input, so that the clear
password never reaches PostgreSQL or its logs:

  scram.py make            prints a new verifier for the password
  scram.py check VERIFIER  exits 0 when the password matches, 1 when it does not
"""

import base64
import hashlib
import hmac
import secrets
import sys

ITERATIONS = 4096  # PostgreSQL's default scram_iterations


def keys(password: str, salt: bytes, iterations: int) -> tuple[str, str]:
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", "sha256").digest()
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.new(salted, b"Server Key", "sha256").digest()
    return base64.b64encode(stored_key).decode(), base64.b64encode(server_key).decode()


def make(password: str) -> str:
    salt = secrets.token_bytes(16)
    stored, server = keys(password, salt, ITERATIONS)
    salt_text = base64.b64encode(salt).decode()
    return f"SCRAM-SHA-256${ITERATIONS}:{salt_text}${stored}:{server}"


def matches(password: str, verifier: str) -> bool:
    try:
        method, rest = verifier.split("$", 1)
        iterations_salt, stored_server = rest.split("$")
        iterations, salt = iterations_salt.split(":")
        stored, server = stored_server.split(":")
    except ValueError:
        return False
    if method != "SCRAM-SHA-256":
        return False
    expected = keys(password, base64.b64decode(salt), int(iterations))
    return hmac.compare_digest(expected[0], stored) and hmac.compare_digest(
        expected[1], server
    )


def main() -> None:
    password = sys.stdin.readline().rstrip("\n")
    if sys.argv[1:2] == ["make"]:
        print(make(password))
    elif sys.argv[1:2] == ["check"] and len(sys.argv) == 3:
        sys.exit(0 if matches(password, sys.argv[2]) else 1)
    else:
        sys.exit(2)


if __name__ == "__main__":
    main()
