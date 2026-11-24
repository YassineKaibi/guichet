"""Check a RabbitMQ password against its stored hash (D-125).

Run on broker by Ansible, the password on standard input and the hash from
``rabbitmqctl export_definitions`` as the argument, so that the password never
appears in a process list:

  rabbitmq_password.py HASH   exits 0 when the password matches, 1 when not

RabbitMQ 4.0 stores base64(salt + sha256(salt + password)) with a 4-byte salt
(``rabbit_password_hashing_sha256``, the default).
"""

import base64
import binascii
import hashlib
import hmac
import sys


def main() -> None:
    password = sys.stdin.readline().rstrip("\n")
    try:
        stored = base64.b64decode(sys.argv[1], validate=True)
    except (IndexError, binascii.Error):
        sys.exit(1)
    salt, digest = stored[:4], stored[4:]
    expected = hashlib.sha256(salt + password.encode()).digest()
    sys.exit(0 if hmac.compare_digest(expected, digest) else 1)


if __name__ == "__main__":
    main()
