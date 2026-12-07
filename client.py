import argparse
import http.client
import json
import random
import sys
import time
import urllib.error
import urllib.request

from cluster import load_cluster, urls as cluster_urls


RETRY = {"not_ready", "no_quorum", "commit_timeout", "leadership_lost",
         "leadership_unconfirmed", "not_leader", "not_caught_up"}

DISTRUSTED = {"no_quorum", "commit_timeout", "leadership_lost", "leadership_unconfirmed"}


class RegistryError(Exception):
    pass


def post_json(base, path, body, timeout=5.0):
    request = urllib.request.Request(
        f"{base}/{path}", json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


class RegistryClient:
    def __init__(self, base_urls, timeout=5.0, deadline=15.0):
        self.urls = list(base_urls)
        self.timeout = timeout
        self.deadline = deadline
        self.leader = None
        self.cursor = random.randrange(len(self.urls))

    @classmethod
    def from_config(cls, path, **kw):
        return cls(list(cluster_urls(load_cluster(path)).values()), **kw)

    def _next_node(self):
        self.cursor = (self.cursor + 1) % len(self.urls)
        return self.urls[self.cursor]

    def call(self, path, body, deadline=None, any_node=False):
        end = time.monotonic() + (deadline if deadline is not None else self.deadline)
        last = "no answer"
        while time.monotonic() < end:
            if any_node:
                base = self._next_node()
            else:
                base = self.leader or self._next_node()
            try:
                reply = post_json(base, path, body,
                                  timeout=min(self.timeout, max(0.5, end - time.monotonic())))
            except (OSError, http.client.HTTPException, ValueError) as e:
                last = f"{base}: {e}"
                if base == self.leader:
                    self.leader = None
                time.sleep(0.15)
                continue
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

    def register(self, name, addr, ttl=None, meta=None, **kw):
        body = {"name": name, "addr": addr}
        if ttl is not None:
            body["ttl"] = ttl
        if meta:
            body["meta"] = meta
        return self.call("register", body, **kw)

    def deregister(self, name, addr, **kw):
        return self.call("deregister", {"name": name, "addr": addr}, **kw)

    def heartbeat(self, name, addr, **kw):
        return self.call("heartbeat", {"name": name, "addr": addr}, **kw)

    def lookup(self, name, one=False, stale_ok=False, consistent=True, **kw):
        body = {"name": name, "one": one, "stale_ok": stale_ok, "consistent": consistent}
        return self.call("lookup", body, any_node=stale_ok, **kw)

    def list_names(self, prefix="", **kw):
        return self.call("list", {"prefix": prefix}, **kw)


def cmd_status(args):
    print(f"{'node':<5} {'role':<10} {'term':>4} {'leader':<6} {'commit':>6} {'applied':>7} "
          f"{'log':>4} {'names':>5} {'inst':>4}  digest")
    for nid, base in cluster_urls(load_cluster(args.config)).items():
        try:
            s = post_json(base, "status", {}, timeout=1.5)
        except (OSError, http.client.HTTPException, ValueError):
            print(f"{nid:<5} unreachable")
            continue
        print(f"{s['node']:<5} {s['role']:<10} {s['term']:>4} {str(s['leader']):<6} "
              f"{s['commit_index']:>6} {s['last_applied']:>7} {s['log_length']:>4} "
              f"{s['names']:>5} {s['instances']:>4}  {s['digest']}")


def cmd_call(client, args):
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
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("register")
    p.add_argument("name")
    p.add_argument("addr")
    p.add_argument("--ttl", type=float)
    p = sub.add_parser("deregister")
    p.add_argument("name")
    p.add_argument("addr")
    p = sub.add_parser("lookup")
    p.add_argument("name")
    p.add_argument("--one", action="store_true", help="return a single instance (round robin)")
    p.add_argument("--stale-ok", action="store_true", help="let any node answer from its own copy")
    p.add_argument("--fast", action="store_true", help="skip the leadership confirmation round")
    p = sub.add_parser("list")
    p.add_argument("prefix", nargs="?", default="")
    sub.add_parser("status")
    p = sub.add_parser("call")
    p.add_argument("name")
    args = parser.parse_args()

    if args.cmd == "status":
        return cmd_status(args)
    client = RegistryClient.from_config(args.config)
    try:
        if args.cmd == "register":
            reply = client.register(args.name, args.addr, ttl=args.ttl)
        elif args.cmd == "deregister":
            reply = client.deregister(args.name, args.addr)
        elif args.cmd == "lookup":
            reply = client.lookup(args.name, one=args.one, stale_ok=args.stale_ok,
                                  consistent=not args.fast)
        elif args.cmd == "list":
            reply = client.list_names(args.prefix)
        else:
            return cmd_call(client, args)
    except RegistryError as e:
        sys.exit(str(e))
    print(json.dumps(reply, indent=2))


if __name__ == "__main__":
    main()