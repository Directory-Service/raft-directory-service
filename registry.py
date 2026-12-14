import asyncio
import copy
import hashlib
import json
import logging
import re
import time
import uuid
from collections import OrderedDict, deque

DEFAULT_TTL = 15.0
MIN_TTL, MAX_TTL = 1.0, 3600.0
COMMIT_TIMEOUT = 3.0
EXPIRY_SCAN = 0.5
QUORUM_WINDOW = 3.0
MAX_INSTANCES = 64
MAX_META_BYTES = 512
MAX_NAMES = 10000
MAX_SESSIONS = 2000
MAX_WAIT = 30.0
ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,30}$")
URL_RE = re.compile(r"^https?://[A-Za-z0-9.\-\[\]:]+$")
ANON = {"kid": "anonymous", "admin": True}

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
        self.owners = {}
        self.versions = {}
        self.sessions = OrderedDict()
        self._change = asyncio.Event()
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
            client, seq = command.get("client"), command.get("seq")
            session = self.sessions.get(client) if isinstance(client, str) else None
            if session is not None and isinstance(seq, int) and seq <= session[0]:
                result = dict(session[1], duplicate=True) if seq == session[0] else {
                    "rejected": "stale_seq"}
            else:
                try:
                    result = self._ops[command["op"]](index, command)
                    result.setdefault("index", index)
                except Exception:
                    self.log.exception("index %d: apply failed for %r", index, command)
                    result = {"rejected": "apply_failed", "index": index}
                if isinstance(client, str) and isinstance(seq, int):
                    self.sessions[client] = [seq, result]
                    self.sessions.move_to_end(client)
                    while len(self.sessions) > MAX_SESSIONS:
                        self.sessions.popitem(last=False)
        else:
            self.log.info("index %d: not a registry command, ignored", index)
        fut = self.pending.pop(cid, None) if cid else None
        if fut is not None and not fut.done():
            fut.set_result(result)

    def _pulse(self):
        event, self._change = self._change, asyncio.Event()
        event.set()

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
            self.owners.pop(name, None)
        self.last_seen.pop((name, addr), None)
        return True

    def _allowed(self, name, c):
        owner = self.owners.get(name)
        return owner is None or owner == c.get("owner") or bool(c.get("admin"))

    def _changed(self, name, index):
        self.versions[name] = index
        self._pulse()

    def _op_register(self, index, c):
        name, addr = c["name"], c["addr"]
        if name in self.table and not self._allowed(name, c):
            return {"rejected": "name_owned"}
        if name not in self.table and len(self.table) >= MAX_NAMES:
            return {"rejected": "too_many_names"}
        insts = self.table.get(name, {})
        replaced = addr in insts
        if not replaced and len(insts) >= MAX_INSTANCES:
            return {"rejected": "too_many_instances"}
        if name not in self.table and c.get("owner"):
            self.owners[name] = c["owner"]
        self.table.setdefault(name, {})[addr] = {
            "rid": index, "ttl": c["ttl"], "meta": c.get("meta") or {}}
        self.expiring.pop((name, addr), None)
        self._touch((name, addr))
        self._changed(name, index)
        return {"rid": index, "replaced": replaced}

    def _op_deregister(self, index, c):
        name, addr = c["name"], c["addr"]
        if name in self.table and not self._allowed(name, c):
            return {"rejected": "forbidden"}
        self.expiring.pop((name, addr), None)
        removed = self._drop(name, addr)
        if removed:
            self._changed(name, index)
        return {"removed": removed}

    def _op_expire(self, index, c):
        key = (c["name"], c["addr"])
        if self.expiring.get(key) == c["cid"]:
            del self.expiring[key]
        entry = self.table.get(c["name"], {}).get(c["addr"])
        if entry is None or entry["rid"] != c["rid"]:
            return {"expired": False}
        self._drop(*key)
        self._changed(c["name"], index)
        return {"expired": True}

    def _state(self):
        return {"table": self.table, "owners": self.owners, "versions": self.versions,
                "sessions": [[c, s] for c, s in self.sessions.items()]}

    def snapshot(self):
        return copy.deepcopy(self._state())

    def restore(self, state):
        state = copy.deepcopy(state)
        self.table, self.owners = state["table"], state["owners"]
        self.versions = state["versions"]
        self.sessions = OrderedDict((c, s) for c, s in state["sessions"])
        self.last_seen.clear()
        self.expiring.clear()
        self._pulse()

    def digest(self):
        blob = json.dumps(self._state(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()[:16]



    def on_role(self, new, old):
        self._pulse()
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


    def _nodes(self):
        return sorted(self.raft.members.values())

    def _not_leader(self):
        self.counts["redirects"] += 1
        r = self.raft
        lid = r.leader_id
        reply = {"ok": False, "error": "not_leader", "leader": lid, "nodes": self._nodes()}
        url = r.members.get(lid) or r.addr_book.get(lid) or self.urls.get(lid)
        if lid and lid != self.node_id and url:
            reply["redirect"] = url
        return reply

    def _ident(self, msg):
        ctx = msg.get("_ctx") or ANON
        fields = {"owner": ctx["kid"], "admin": bool(ctx["admin"])}
        client, seq = msg.get("client"), msg.get("seq")
        if client is not None or seq is not None:
            if (not isinstance(client, str) or not 1 <= len(client) <= 64
                    or isinstance(seq, bool) or not isinstance(seq, int) or seq < 1):
                return None, bad("client must be a string and seq a positive integer")
            fields.update(client=client, seq=seq)
        return fields, None

    async def _commit(self, op, fields):
        """Append a command and wait until it is committed and applied here."""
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
        return {"ok": True, **result, "term": r.term, "leader": self.node_id,
                "nodes": self._nodes()}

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

    @staticmethod
    def _match(meta, attrs):
        return all(meta.get(k) == v for k, v in attrs.items())

    def _live(self, name, stale, attrs=None):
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
            if attrs and not self._match(entry["meta"], attrs):
                continue
            rows.append({"addr": addr, "rid": entry["rid"], "ttl": entry["ttl"],
                         "meta": entry["meta"]})
        return rows

    def _answer(self, name, one, stale, attrs=None):
        rows = self._live(name, stale, attrs)
        if one and rows:
            i = self.rr.get(name, 0) % len(rows)
            self.rr[name] = i + 1
            rows = [rows[i]]
        r = self.raft
        return {"ok": True, "name": name, "found": bool(rows), "instances": rows,
                "stale": stale, "served_by": self.node_id, "leader": r.leader_id,
                "term": r.term, "commit_index": r.commit_index, "applied": r.last_applied,
                "index": self.versions.get(name, 0), "nodes": self._nodes()}

    @staticmethod
    def _check_attrs(attrs):
        if attrs is None:
            return None
        if (not isinstance(attrs, dict) or len(attrs) > 8
                or any(not isinstance(k, str) or isinstance(v, (dict, list)) for k, v in attrs.items())):
            return bad("attrs must be an object of at most 8 scalar values")
        return None

    async def handle_register(self, msg):
        err = check_name(msg.get("name")) or check_addr(msg.get("addr"))
        if err:
            return err
        ttl = msg.get("ttl", DEFAULT_TTL)
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not MIN_TTL <= ttl <= MAX_TTL:
            return bad(f"ttl must be a number between {MIN_TTL:g} and {MAX_TTL:g}")
        meta = msg.get("meta") or {}
        if (not isinstance(meta, dict) or len(json.dumps(meta)) > MAX_META_BYTES
                or any(isinstance(v, (dict, list)) for v in meta.values())):
            return bad(f"meta must be a flat object of at most {MAX_META_BYTES} bytes")
        ident, err = self._ident(msg)
        if err:
            return err
        self.counts["register"] += 1
        reply = await self._commit("register", {"name": msg["name"], "addr": msg["addr"],
                                                "ttl": float(ttl), "meta": meta, **ident})
        if reply.get("ok"):
            reply["ttl"] = float(ttl)
        return reply

    async def handle_deregister(self, msg):
        err = check_name(msg.get("name")) or check_addr(msg.get("addr"))
        if err:
            return err
        ident, err = self._ident(msg)
        if err:
            return err
        self.counts["deregister"] += 1
        return await self._commit("deregister", {"name": msg["name"], "addr": msg["addr"], **ident})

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
        ctx = msg.get("_ctx") or ANON
        if not ctx["admin"] and self.owners.get(key[0]) not in (None, ctx["kid"]):
            return {"ok": False, "error": "forbidden"}
        self.counts["heartbeat"] += 1
        self.last_seen[key] = time.monotonic()
        return {"ok": True, "ttl": entry["ttl"], "rid": entry["rid"], "leader": self.node_id}

    async def handle_lookup(self, msg):
        err = check_name(msg.get("name")) or self._check_attrs(msg.get("attrs"))
        if err:
            return err
        name, attrs, one = msg["name"], msg.get("attrs"), bool(msg.get("one"))
        self.counts["lookup"] += 1
        r = self.raft
        if r.role != "leader" and msg.get("stale_ok"):
            min_index = msg.get("min_index")
            min_index = min_index if isinstance(min_index, int) and not isinstance(min_index, bool) else 0
            if (r.commit_index == 0 and r.entries) or r.last_applied < min_index:
                return {"ok": False, "error": "not_caught_up", "applied": r.last_applied}
            return self._answer(name, one, True, attrs)
        gate = await self._read_gate(msg)
        if gate is not None:
            return gate
        wait_index = msg.get("wait_index")
        if isinstance(wait_index, int) and not isinstance(wait_index, bool):
            end = time.monotonic() + min(float(msg.get("wait_ms") or 0), MAX_WAIT * 1000) / 1000
            waited = False
            while self.versions.get(name, 0) <= wait_index:
                event, left = self._change, end - time.monotonic()
                if left <= 0:
                    break
                try:
                    await asyncio.wait_for(event.wait(), left)
                except asyncio.TimeoutError:
                    break
                waited = True
                if r.role != "leader":
                    return self._not_leader()
            if waited:
                gate = await self._read_gate(msg)
                if gate is not None:
                    return gate
        return self._answer(name, one, False, attrs)

    async def handle_find(self, msg):
        attrs, prefix = msg.get("attrs"), msg.get("prefix") or ""
        err = self._check_attrs(attrs)
        if err or not attrs or not isinstance(prefix, str):
            return err or bad("attrs (a non-empty object) is required, prefix must be a string")
        gate = await self._read_gate(msg)
        if gate is not None:
            return gate
        found = []
        for name in sorted(self.table):
            if name.startswith(prefix):
                rows = self._live(name, False, attrs)
                if rows:
                    found.append({"name": name, "instances": rows})
        return {"ok": True, "matches": found[:200], "leader": self.node_id,
                "term": self.raft.term, "commit_index": self.raft.commit_index}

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
                "leader": self.node_id, "term": self.raft.term,
                "commit_index": self.raft.commit_index}

    async def handle_add_server(self, msg):
        node_id, url = msg.get("id"), msg.get("url")
        if not isinstance(node_id, str) or not ID_RE.match(node_id):
            return bad("id must match [A-Za-z0-9][A-Za-z0-9_-]{0,30}")
        if not isinstance(url, str) or not URL_RE.match(url):
            return bad("url must look like http://host:port")
        reply = await self.raft.add_server(node_id, url)
        return self._not_leader() if reply.get("error") == "not_leader" else reply

    async def handle_remove_server(self, msg):
        node_id = msg.get("id")
        if not isinstance(node_id, str) or not ID_RE.match(node_id):
            return bad("id must match [A-Za-z0-9][A-Za-z0-9_-]{0,30}")
        reply = await self.raft.remove_server(node_id)
        return self._not_leader() if reply.get("error") == "not_leader" else reply

    async def handle_members(self, msg):
        r = self.raft
        return {"ok": True, "members": dict(sorted(r.members.items())),
                "learners": dict(r.learners), "leader": r.leader_id,
                "config_index": r.config_index}


    def _ms(self, p):
        data = sorted(self.latency)
        return round(1000 * data[min(len(data) - 1, int(p * len(data)))], 2) if data else None

    async def handle_status(self, msg):
        r = self.raft
        reply = {"node": self.node_id, **r.status(),
                 "names": len(self.table),
                 "instances": sum(len(v) for v in self.table.values()),
                 "sessions": len(self.sessions),
                 "digest": self.digest(), "counts": self.counts,
                 "commit_latency_ms": {"n": len(self.latency), "p50": self._ms(0.5),
                                       "p95": self._ms(0.95), "max": self._ms(1.0)}}
        if r.role == "leader":
            reply["peer_ack_age_s"] = r.peer_ages()
        return reply

    async def handle_dump(self, msg):
        reply = await self.handle_status(msg)
        reply["table"] = self.table
        reply["owners"] = self.owners
        return reply
