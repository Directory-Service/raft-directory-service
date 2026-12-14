import hashlib
import hmac
import json
import secrets
import time
from collections import OrderedDict

WINDOW = 120.0
PEER = {"request_vote", "pre_vote", "append_entries", "install_snapshot"}
ADMIN = {"fault", "propose", "dump", "add_server", "remove_server"}


def canonical(body):
    return json.dumps(body, sort_keys=True, separators=(",", ":"))


def _mac(key, path, kid, ts, nonce, body):
    msg = f"{path}|{kid}|{ts}|{nonce}|{canonical(body)}".encode()
    return hmac.new(bytes.fromhex(key), msg, hashlib.sha256).hexdigest()


def sign(kid, key, path, body):
    body = {k: v for k, v in body.items() if k != "_auth"}
    ts, nonce = round(time.time(), 3), secrets.token_hex(8)
    body["_auth"] = {"kid": kid, "ts": ts, "nonce": nonce, "mac": _mac(key, path, kid, ts, nonce, body)}
    return body


def load_secrets(path):
    import os
    with open(path) as f:
        data = json.load(f)
    if os.name == "posix" and os.stat(path).st_mode & 0o077:
        print(f"warning: {path} is readable by other users (chmod 600 it)")
    return data


class Policy:
    def __init__(self, secrets_data, window=WINDOW):
        self.keys = {"cluster": (secrets_data["cluster_key"], True)}
        for kid, spec in secrets_data.get("keys", {}).items():
            self.keys[kid] = (spec["key"], bool(spec.get("admin")))
        self.window = window
        self.seen = OrderedDict()

    def check(self, path, body):
        """Returns (context, None) for an acceptable request or (None, reason)."""
        auth = body.get("_auth")
        if not isinstance(auth, dict):
            return None, "missing _auth"
        kid, ts, nonce, mac = (auth.get(k) for k in ("kid", "ts", "nonce", "mac"))
        if kid not in self.keys or not isinstance(ts, (int, float)) or not isinstance(nonce, str):
            return None, "unknown key id"
        key, admin = self.keys[kid]
        rest = {k: v for k, v in body.items() if k != "_auth"}
        if not isinstance(mac, str) or not hmac.compare_digest(mac, _mac(key, path, kid, ts, nonce, rest)):
            return None, "bad MAC"
        now = time.time()
        if abs(now - ts) > self.window:
            return None, f"timestamp outside the {self.window:g}s window (clock skew {now - ts:+.0f}s)"
        while self.seen and next(iter(self.seen.values())) < now - self.window:
            self.seen.popitem(last=False)
        if nonce in self.seen:
            return None, "replayed message"
        self.seen[nonce] = now
        if len(self.seen) > 200000:
            self.seen.popitem(last=False)
        if path in PEER and kid != "cluster":
            return None, "node-to-node traffic needs the cluster key"
        if path in ADMIN and not admin:
            return None, "admin key required"
        return {"kid": kid, "admin": admin}, None
