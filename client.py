import argparse
import http.client
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
import uuid

import auth
from cluster import load_cluster, urls as cluster_urls

RETRY = {"not_ready", "no_quorum", "commit_timeout", "leadership_lost",
         "leadership_unconfirmed", "not_leader", "not_caught_up"}
DISTRUSTED = {"no_quorum", "commit_timeout", "leadership_lost", "leadership_unconfirmed"}


class RegistryError(Exception):
    pass


def post_json(base, path, body, timeout=5.0, key_id=None, key=None):
    if key:
        body = auth.sign(key_id, key, path, body)
    request = urllib.request.Request(
        f"{base}/{path}", json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def credentials(key_id=None, key=None, secrets_file=None):
    key_id = key_id or os.environ.get("DS_KEY_ID")
    key = key or os.environ.get("DS_KEY")
    if secrets_file and key_id and not key:
        data = auth.load_secrets(secrets_file)
        key = data["cluster_key"] if key_id == "cluster" else data["keys"][key_id]["key"]
    if bool(key_id) != bool(key):
        raise ValueError("both key and ID needs to be provided")
    return key_id, key


class RegistryClient:
    def __init__(self, base_urls, timeout=5.0, deadline=15.0, key_id=None, key=None):
        self.urls = list(base_urls)
        self.timeout = timeout
        self.deadline = deadline
        self.key_id, self.key = credentials(key_id, key)
        self.leader = None
        self.cursor = random.randrange(len(self.urls))
        self.client_id = uuid.uuid4().hex[:16]
        self.seq = 0
        self.seen_index = 0

    @classmethod
    def from_config(cls, path, **kw):
        return cls(list(cluster_urls(load_cluster(path)).values()), **kw)

    def _next_node(self):
        self.cursor = (self.cursor + 1) % len(self.urls)
        return self.urls[self.cursor]

    def _learn(self, reply):
        for url in reply.get("nodes") or ():
            if url not in self.urls:
                self.urls.append(url)
        for field in ("index", "applied", "commit_index"):
            value = reply.get(field)
            if isinstance(value, int) and value > self.seen_index:
                self.seen_index = value

    def call(self, path, body, deadline=None, any_node=False, timeout=None):
        end = time.monotonic() + (deadline if deadline is not None else self.deadline)
        last = "no answer"
        while time.monotonic() < end:
            base = self._next_node() if any_node else (self.leader or self._next_node())
            try:
                reply = post_json(base, path, body, key_id=self.key_id, key=self.key,
                                  timeout=min(timeout or self.timeout, max(0.5, end - time.monotonic())))
            except (OSError, http.client.HTTPException, ValueError) as e:
                last = f"{base}: {e}"
                if base == self.leader:
                    self.leader = None
                time.sleep(0.15)
                continue
            self._learn(reply)
            if reply.get("ok"):
                if not reply.get("stale"):
                    self.leader = base
                return reply
            error = reply.get("error")
            last = f"{base}: {error}"
            if error == "not_leader":
                self.leader = reply.get("redirect")
                time.sleep(0.05 if self.leader else 0.25)
                continue
            if error in RETRY:
                if error in DISTRUSTED:
                    self.leader = None
                if error != "commit_timeout":
                    time.sleep(0.25)
                continue
            return reply
        raise RegistryError(f"{path}: no answer within the deadline ({last})")

    def _write(self, path, body, **kw):
        self.seq += 1
        return self.call(path, {**body, "client": self.client_id, "seq": self.seq}, **kw)

    def register(self, name, addr, ttl=None, meta=None, **kw):
        body = {"name": name, "addr": addr}
        if ttl is not None:
            body["ttl"] = ttl
        if meta:
            body["meta"] = meta
        return self._write("register", body, **kw)

    def deregister(self, name, addr, **kw):
        return self._write("deregister", {"name": name, "addr": addr}, **kw)

    def heartbeat(self, name, addr, **kw):
        return self.call("heartbeat", {"name": name, "addr": addr}, **kw)

    def lookup(self, name, one=False, stale_ok=False, consistent=True, attrs=None, **kw):
        body = {"name": name, "one": one, "stale_ok": stale_ok, "consistent": consistent}
        if attrs:
            body["attrs"] = attrs
        if stale_ok:
            body["min_index"] = self.seen_index
        return self.call("lookup", body, any_node=stale_ok, **kw)

    def watch(self, name, index=0, wait=25.0, attrs=None, **kw):
        """Block until `name` changed after version `index` (or `wait` seconds passed), then
        return the lookup answer; its 'index' is the version to pass to the next watch."""
        body = {"name": name, "wait_index": index, "wait_ms": int(wait * 1000)}
        if attrs:
            body["attrs"] = attrs
        return self.call("lookup", body, timeout=wait + 5, deadline=wait + 20, **kw)

    def find(self, attrs, prefix="", **kw):
        return self.call("find", {"attrs": attrs, "prefix": prefix}, **kw)

    def list_names(self, prefix="", **kw):
        return self.call("list", {"prefix": prefix}, **kw)

    def members(self, **kw):
        return self.call("members", {}, any_node=True, **kw)

    def add_node(self, node_id, url, **kw):
        return self.call("add_server", {"id": node_id, "url": url}, timeout=45, deadline=60, **kw)

    def remove_node(self, node_id, **kw):
        return self.call("remove_server", {"id": node_id}, timeout=45, deadline=60, **kw)


def pairs(items):
    out = {}
    for item in items or ():
        key, _, value = item.partition("=")
        out[key] = int(value) if value.lstrip("-").isdigit() else value
    return out


def cmd_status(args, creds):
    print(f"{'node':<5} {'role':<10} {'term':>4} {'leader':<6} {'commit':>6} {'applied':>7} "
          f"{'log':>4} {'snap':>4} {'names':>5} {'inst':>4}  digest")
    for nid, base in cluster_urls(load_cluster(args.config)).items():
        try:
            s = post_json(base, "status", {}, timeout=1.5, **creds)
        except (OSError, http.client.HTTPException, ValueError):
            print(f"{nid:<5} unreachable")
            continue
        if not s.get("node"):
            print(f"{nid:<5} refused: {s.get('error')} {s.get('detail', '')}")
            continue
        print(f"{s['node']:<5} {s['role']:<10} {s['term']:>4} {str(s['leader']):<6} "
              f"{s['commit_index']:>6} {s['last_applied']:>7} {s['log_length']:>4} "
              f"{s['snap_index']:>4} {s['names']:>5} {s['instances']:>4}  {s['digest']}")


def cmd_call(client, args):
    """What a real caller does: resolve the name, then try instances until one answers."""
    reply = client.lookup(args.name)
    instances = [i["addr"] for i in reply.get("instances", [])]
    if not instances:
        sys.exit(f"{args.name}: no live instance")
    random.shuffle(instances)
    for addr in instances:
        try:
            with urllib.request.urlopen(f"http://{addr}/", timeout=2) as response:
                print(f"{addr} -> {response.read().decode().strip()}")
                return
        except (OSError, http.client.HTTPException) as e:
            print(f"{addr} failed ({e}), trying next", file=sys.stderr)
    sys.exit(f"{args.name}: every listed instance failed")


def main():
    parser = argparse.ArgumentParser(description="service directory client")
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--key-id")
    parser.add_argument("--key")
    parser.add_argument("--secrets", help="read the key for --key-id from this secrets file")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("register")
    p.add_argument("name")
    p.add_argument("addr")
    p.add_argument("--ttl", type=float)
    p.add_argument("--meta", action="append", help="key=value, repeatable")
    p = sub.add_parser("deregister")
    p.add_argument("name")
    p.add_argument("addr")
    p = sub.add_parser("lookup")
    p.add_argument("name")
    p.add_argument("--one", action="store_true", help="return a single instance (round robin)")
    p.add_argument("--attr", action="append", help="only instances whose metadata has key=value")
    p.add_argument("--stale-ok", action="store_true", help="let any node answer from its own copy")
    p.add_argument("--fast", action="store_true", help="skip the leadership confirmation round")
    p = sub.add_parser("watch")
    p.add_argument("name")
    p.add_argument("--index", type=int, default=0)
    p = sub.add_parser("find")
    p.add_argument("--attr", action="append", required=True)
    p.add_argument("--prefix", default="")
    p = sub.add_parser("list")
    p.add_argument("prefix", nargs="?", default="")
    sub.add_parser("status")
    sub.add_parser("members")
    p = sub.add_parser("add-node")
    p.add_argument("id")
    p.add_argument("url")
    p = sub.add_parser("remove-node")
    p.add_argument("id")
    p = sub.add_parser("call")
    p.add_argument("name")
    p = sub.add_parser("raw")
    p.add_argument("target", help="host:port of one node")
    p.add_argument("path")
    p.add_argument("body", nargs="?", default="{}")
    args = parser.parse_args()

    key_id, key = credentials(args.key_id, args.key, args.secrets)
    creds = {"key_id": key_id, "key": key}
    if args.cmd == "status":
        return cmd_status(args, creds)
    if args.cmd == "raw":
        try:
            reply = post_json(f"http://{args.target}", args.path, json.loads(args.body), timeout=8, **creds)
        except urllib.error.URLError as e:
            sys.exit(str(e))
        return print(json.dumps(reply))
    client = RegistryClient.from_config(args.config, **creds)
    try:
        if args.cmd == "register":
            reply = client.register(args.name, args.addr, ttl=args.ttl, meta=pairs(args.meta))
        elif args.cmd == "deregister":
            reply = client.deregister(args.name, args.addr)
        elif args.cmd == "lookup":
            reply = client.lookup(args.name, one=args.one, stale_ok=args.stale_ok,
                                  consistent=not args.fast, attrs=pairs(args.attr))
        elif args.cmd == "watch":
            reply = client.watch(args.name, args.index)
        elif args.cmd == "find":
            reply = client.find(pairs(args.attr), args.prefix)
        elif args.cmd == "list":
            reply = client.list_names(args.prefix)
        elif args.cmd == "members":
            reply = client.members()
        elif args.cmd == "add-node":
            reply = client.add_node(args.id, args.url)
        elif args.cmd == "remove-node":
            reply = client.remove_node(args.id)
        else:
            return cmd_call(client, args)
    except RegistryError as e:
        sys.exit(str(e))
    print(json.dumps(reply, indent=2))


if __name__ == "__main__":
    main()
