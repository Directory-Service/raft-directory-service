import json
import os
import secrets
import sys

ids = sys.argv[1:] or ["payment-team", "shop-team", "ops"]
data = {"cluster_key": secrets.token_hex(32),
        "keys": {i: {"key": secrets.token_hex(32), "admin": i == "ops" or i.endswith("-admin")}
                 for i in ids}}
if os.path.exists("secrets.json"):
    sys.exit("secrets.json exists; delete it first if you really want new keys")
with open("secrets.json", "w") as f:
    json.dump(data, f, indent=2)
os.chmod("secrets.json", 0o600)
for i, spec in data["keys"].items():
    print(f"{i:<14} admin={spec['admin']}   export DS_KEY_ID={i} DS_KEY={spec['key']}")
