import asyncio
import hashlib
import json
import logging
import re
import time
import uuid
from collections import deque

DEFAULT_TTL = 15.0
MIN_TTL, MAX_TTL = 1.0, 3600.0
COMMIT_TIMEOUT = 3.0
EXPIRY_SCAN = 0.5
QUORUM_WINDOW = 3.0
MAX_INSTANCES = 64
MAX_META_BYTES = 512

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ADDR_RE = re.compile(r"^(?:[A-Za-z0-9.-]+|\[[0-9A-Fa-f:]+\]):(\d{1,5})$")


class NotCommitted(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def bad(detail):
    return {"ok": False, "error": "bad_request", "detail": detail}


def check_name(name):
    if not isinstance(name, str) or not NAME_RE.match(name):
        return bad("name must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
    return None


def check_addr(addr):
    m = ADDR_RE.match(addr) if isinstance(addr, str) else None
    if not m or not 1 <= int(m.group(1)) <= 65535:
        return bad("addr must look like host:port")
    return None


class Registry:
    def __init__(self, node_id, urls):
        self.node_id = node_id
        self.urls = urls
        self.raft = None
        self.log = logging.getLogger(f"{node_id}.registry")

        self.table = {}
        self.pending = {}
        self.last_seen = {}
        self.expiring = {}
        self.rr = {}
        self.latency = deque(maxlen=5000)
        self.counts = {"register": 0, "deregister": 0, "heartbeat": 0, "lookup": 0,
                       "expired": 0, "redirects": 0}
        self._scanner = None
        self._ops = {"register": self._op_register,
                     "deregister": self._op_deregister,
                     "expire": self._op_expire}

    def attach(self, raft):
        self.raft = raft

    def start(self):
        self._scanner = asyncio.create_task(self._expiry_loop())

    async def close(self):
        if self._scanner:
            self._scanner.cancel()

    def apply(self, index, command):
        result = None
        cid = None
        if isinstance(command, dict) and command.get("op") in self._ops:
            cid = command.get("cid")
            try:
                result = self._ops[command["op"]](index, command)
            except Exception:
                self.log.exception("index %d: apply failed for %r", index, command)
                result = {"rejected": "apply_failed"}
        else:
            self.log.info("index %d: not a registry command, ignored", index)
        fut = self.pending.pop(cid, None) if cid else None
        if fut is not None and not fut.done():
            fut.set_result(result)

    def _touch(self, key):
        if self.raft is not None and self.raft.role == "leader":
            self.last_seen[key] = time.monotonic()

    def _drop(self, name, addr):
        insts = self.table.get(name)
        if insts is None or addr not in insts:
            return False
        del insts[addr]
        if not insts:
            del self.table[name]
        self.last_seen.pop((name, addr), None)
        return True

    def _op_register(self, index, c):
        name, addr = c["name"], c["addr"]
        insts = self.table.get(name, {})
        replaced = addr in insts
        if not replaced and len(insts) >= MAX_INSTANCES:
            return {"rejected": "too_many_instances"}
        self.table.setdefault(name, {})[addr] = {
            "rid": index, "ttl": c["ttl"], "meta": c.get("meta") or {}}
        self.expiring.pop((name, addr), None)
        self._touch((name, addr))
        return {"rid": index, "replaced": replaced}

    def _op_deregister(self, index, c):
        self.expiring.pop((c["name"], c["addr"]), None)
        return {"removed": self._drop(c["name"], c["addr"])}

    def _op_expire(self, index, c):
        key = (c["name"], c["addr"])
        if self.expiring.get(key) == c["cid"]:
            del self.expiring[key]
        entry = self.table.get(c["name"], {}).get(c["addr"])
        if entry is None or entry["rid"] != c["rid"]:
            return {"expired": False}
        self._drop(*key)
        return {"expired": True}

    def digest(self):
        blob = json.dumps(self.table, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()[:16]

    def on_role(self, new, old):
        if new == "leader":
            self.last_seen.clear()
            self.expiring.clear()
            self.rr.clear()
            self.log.info("leader: expiry clocks restart when the first entry commits")
        elif old == "leader":
            self.last_seen.clear()
            self.expiring.clear()
            for fut in list(self.pending.values()):
                if not fut.done():
                    fut.set_exception(NotCommitted("leadership_lost"))
            self.pending.clear()

    async def _expiry_loop(self):
        while True:
            await asyncio.sleep(EXPIRY_SCAN)
            try:
                self._scan()
            except Exception:
                self.log.exception("expiry scan failed")

    def _scan(self):
        r = self.raft
        if not r.is_ready():
            return
        now = time.monotonic()
        for name, insts in list(self.table.items()):
            for addr, entry in list(insts.items()):
                key = (name, addr)
                if key in self.expiring:
                    continue
                seen = self.last_seen.setdefault(key, now)
                if now - seen <= entry["ttl"]:
                    continue
                cid = uuid.uuid4().hex
                cmd = {"op": "expire", "cid": cid, "name": name, "addr": addr,
                       "rid": entry["rid"]}
                if r.propose(cmd) is None:
                    return
                self.expiring[key] = cid
                self.counts["expired"] += 1
                self.log.info("silent for %.1fs, proposing expire of %s at %s (rid %d)",
                              now - seen, name, addr, entry["rid"])

    def _not_leader(self):
        self.counts["redirects"] += 1
        lid = self.raft.leader_id
        reply = {"ok": False, "error": "not_leader", "leader": lid}
        if lid and lid != self.node_id and lid in self.urls:
            reply["redirect"] = self.urls[lid]
        return reply

    async def _commit(self, op, fields):
        r = self.raft
        if r.role != "leader":
            return self._not_leader()
        cid = uuid.uuid4().hex
        fut = asyncio.get_running_loop().create_future()
        self.pending[cid] = fut
        started = time.monotonic()
        if r.propose({"op": op, "cid": cid, **fields}) is None:
            self.pending.pop(cid, None)
            return self._not_leader()
        try:
            result = await asyncio.wait_for(fut, COMMIT_TIMEOUT)
        except asyncio.TimeoutError:
            return {"ok": False, "error": "commit_timeout", "outcome": "unknown"}
        except NotCommitted as e:
            return {"ok": False, "error": e.reason, "outcome": "unknown"}
        finally:
            self.pending.pop(cid, None)
        self.latency.append(time.monotonic() - started)
        if result.get("rejected"):
            return {"ok": False, "error": result["rejected"]}
        return {"ok": True, **result, "term": r.term, "leader": self.node_id}

    async def _read_gate(self, msg):
        r = self.raft
        if r.role != "leader":
            return self._not_leader()
        if not r.is_ready():
            return {"ok": False, "error": "not_ready"}
        if msg.get("consistent", True) and not await r.confirm_leadership():
            if r.role != "leader":
                return self._not_leader()
            return {"ok": False, "error": "leadership_unconfirmed"}
        if r.role != "leader":
            return self._not_leader()
        return None

    def _live(self, name, stale):
        now = time.monotonic()
        insts = self.table.get(name, {})
        rows = []
        for addr in sorted(insts):
            entry = insts[addr]
            key = (name, addr)
            if not stale:
                seen = self.last_seen.get(key)
                if key in self.expiring or (seen is not None and now - seen > entry["ttl"]):
                    continue
            rows.append({"addr": addr, "rid": entry["rid"], "ttl": entry["ttl"],
                         "meta": entry["meta"]})
        return rows

    def _answer(self, name, one, stale):
        rows = self._live(name, stale)
        if one and rows:
            i = self.rr.get(name, 0) % len(rows)
            self.rr[name] = i + 1
            rows = [rows[i]]
        return {"ok": True, "name": name, "found": bool(rows), "instances": rows,
                "stale": stale, "served_by": self.node_id, "leader": self.raft.leader_id,
                "term": self.raft.term, "commit_index": self.raft.commit_index}

    async def handle_register(self, msg):
        err = check_name(msg.get("name")) or check_addr(msg.get("addr"))
        if err:
            return err
        ttl = msg.get("ttl", DEFAULT_TTL)
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not MIN_TTL <= ttl <= MAX_TTL:
            return bad(f"ttl must be a number between {MIN_TTL:g} and {MAX_TTL:g}")
        meta = msg.get("meta") or {}
        if not isinstance(meta, dict) or len(json.dumps(meta)) > MAX_META_BYTES:
            return bad(f"meta must be an object of at most {MAX_META_BYTES} bytes")
        self.counts["register"] += 1
        reply = await self._commit("register", {"name": msg["name"], "addr": msg["addr"],
                                                "ttl": float(ttl), "meta": meta})
        if reply.get("ok"):
            reply["ttl"] = float(ttl)
        return reply

    async def handle_deregister(self, msg):
        err = check_name(msg.get("name")) or check_addr(msg.get("addr"))
        if err:
            return err
        self.counts["deregister"] += 1
        return await self._commit("deregister", {"name": msg["name"], "addr": msg["addr"]})

    async def handle_heartbeat(self, msg):
        err = check_name(msg.get("name")) or check_addr(msg.get("addr"))
        if err:
            return err
        r = self.raft
        if r.role != "leader":
            return self._not_leader()
        if not r.is_ready():
            return {"ok": False, "error": "not_ready"}
        if not r.has_recent_quorum(QUORUM_WINDOW):
            return {"ok": False, "error": "no_quorum"}
        key = (msg["name"], msg["addr"])
        entry = self.table.get(key[0], {}).get(key[1])
        if entry is None or key in self.expiring:
            return {"ok": False, "error": "unknown_registration"}
        self.counts["heartbeat"] += 1
        self.last_seen[key] = time.monotonic()
        return {"ok": True, "ttl": entry["ttl"], "rid": entry["rid"], "leader": self.node_id}

    async def handle_lookup(self, msg):
        err = check_name(msg.get("name"))
        if err:
            return err
        self.counts["lookup"] += 1
        one = bool(msg.get("one"))
        if self.raft.role != "leader" and msg.get("stale_ok"):
            if self.raft.commit_index == 0 and self.raft.entries:
                return {"ok": False, "error": "not_caught_up"}
            return self._answer(msg["name"], one, stale=True)
        gate = await self._read_gate(msg)
        if gate is not None:
            return gate
        return self._answer(msg["name"], one, stale=False)

    async def handle_list(self, msg):
        prefix = msg.get("prefix") or ""
        if not isinstance(prefix, str):
            return bad("prefix must be a string")
        gate = await self._read_gate(msg)
        if gate is not None:
            return gate
        names = {n: len(self._live(n, stale=False)) for n in sorted(self.table)
                 if n.startswith(prefix)}
        return {"ok": True, "names": {n: c for n, c in names.items() if c},
                "leader": self.node_id, "term": self.raft.term}

    def _ms(self, p):
        data = sorted(self.latency)
        return round(1000 * data[min(len(data) - 1, int(p * len(data)))], 2) if data else None

    async def handle_status(self, msg):
        r = self.raft
        return {"node": self.node_id, **r.status(),
                "names": len(self.table),
                "instances": sum(len(v) for v in self.table.values()),
                "digest": self.digest(), "counts": self.counts,
                "commit_latency_ms": {"n": len(self.latency), "p50": self._ms(0.5),
                                      "p95": self._ms(0.95), "max": self._ms(1.0)}}

    async def handle_dump(self, msg):
        reply = await self.handle_status(msg)
        reply["table"] = self.table
        return reply
