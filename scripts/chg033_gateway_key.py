"""CHG-033: print a new gateway key.

The same value goes in two places and nowhere else: this API's .env as
GATEWAY_KEY (or GATEWAY_KEY_PREVIOUS during a rotation) and the suite
gateway's secrets file. Run it from the repository root:

    python scripts/chg033_gateway_key.py
"""
import secrets

if __name__ == "__main__":
    print(secrets.token_urlsafe(32))
