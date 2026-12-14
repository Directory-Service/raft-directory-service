import asyncio
import json
import logging
import os
import random
import time

HEARTBEAT_INTERVAL = 0.3
ELECTION_TIMEOUT = (1.5, 3.0)
BATCH_DELAY = 0.005
STICKY_WINDOW = 1.0
SNAPSHOT_EVERY = int(os.environ.get("DS_SNAPSHOT_EVERY", "200"))
CONFIG = "config"


def is_config(command):
    return isinstance(command, dict) and command.get("raft") == CONFIG


class Raft:
    def __init__(self, node_id, members, send, apply, data_dir="data", on_role=None,
                 snapshot=None, restore=None, addr_book=None):
        self.node_id = node_id
        self.bootstrap = dict(members)
        self.members = dict(members)
        self.learners = {}
        self.addr_book = addr_book if addr_book is not None else {}
        self.send = send
        self.apply = apply
        self.on_role = on_role
        self.snapshot_fn = snapshot
        self.restore_fn = restore
        self.path = os.path.join(data_dir, f"{node_id}.json")
        os.makedirs(data_dir, exist_ok=True)
        self.log = logging.getLogger(node_id)

        self.role = "follower"
        self.term = 0
        self.voted_for = None
        self.snap_index = 0
        self.snap_term = 0
        self.snap_state = None
        self.snap_config = None
        self.entries = []
        self.config_index = 0
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.next_index = {}
        self.match_index = {}
        self.deadline = 0.0
        self.tasks = set()
        self.last_contact = -1e9

        self.noop_index = None
        self.ack_time = {}
        self.inflight = set()
        self.wakeup = None
        self._load()
        self._refresh_config()


    def _load(self):
        if os.path.exists(self.path):
            with open(self.path) as f:
                saved = json.load(f)
            self.term = saved["term"]
            self.voted_for = saved["voted_for"]
            self.entries = saved.get("entries", [])
            self.snap_index = saved.get("snap_index", 0)
            self.snap_term = saved.get("snap_term", 0)
            self.snap_state = saved.get("snap_state")
            self.snap_config = saved.get("snap_config")
            self.commit_index = self.last_applied = self.snap_index

    def _save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            state = {"term": self.term, "voted_for": self.voted_for, "entries": self.entries,
                     "snap_index": self.snap_index, "snap_term": self.snap_term,
                     "snap_state": self.snap_state, "snap_config": self.snap_config}
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)


    def _last_index(self):
        return self.snap_index + len(self.entries)

    def _entry(self, index):
        return self.entries[index - self.snap_index - 1]

    def _term_at(self, index):
        if index <= 0:
            return 0
        if index == self.snap_index:
            return self.snap_term
        return self._entry(index)["term"]

    def _last(self):
        last = self._last_index()
        return last, self._term_at(last)

    def _config_upto(self, index):
        for i in range(index, self.snap_index, -1):
            command = self._entry(i)["command"]
            if is_config(command):
                return dict(command["members"])
        return dict(self.snap_config if self.snap_config is not None else self.bootstrap)


    def _refresh_config(self):
        found = None
        for i in range(self._last_index(), self.snap_index, -1):
            command = self._entry(i)["command"]
            if is_config(command):
                found = (i, command["members"])
                break
        if found:
            self.config_index, members = found
        else:
            self.config_index = self.snap_index
            members = self.snap_config if self.snap_config is not None else self.bootstrap
        self.members = dict(members)
        for p in list(self.learners):
            if p in self.members:
                del self.learners[p]
        self._publish_addresses()
        self._sync_progress()

    def _publish_addresses(self):
        for pid, url in {**self.members, **self.learners}.items():
            if pid != self.node_id:
                self.addr_book[pid] = url

    def _majority(self):
        return len(self.members) // 2 + 1

    def _is_voter(self):
        return self.node_id in self.members

    def _voters(self):
        return [m for m in self.members if m != self.node_id]

    def _targets(self):
        return self._voters() + [p for p in self.learners if p not in self.members]

    def _sync_progress(self):
        if self.role != "leader":
            return
        targets = set(self._targets())
        for p in targets:
            self.next_index.setdefault(p, self._last_index() + 1)
            self.match_index.setdefault(p, 0)
        for p in list(self.next_index):
            if p not in targets:
                del self.next_index[p]
                self.match_index.pop(p, None)
                self.ack_time.pop(p, None)


    def _reset_timer(self):
        now = asyncio.get_running_loop().time()
        self.deadline = now + random.uniform(*ELECTION_TIMEOUT)

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _kick(self):
        if self.wakeup is not None:
            self.wakeup.set()

    def _set_role(self, role):
        old = self.role
        self.role = role
        if old != role and self.on_role is not None:
            try:
                self.on_role(role, old)
            except Exception:
                self.log.exception("on_role hook failed")

    def status(self):
        return {"role": self.role, "term": self.term, "leader": self.leader_id,
                "commit_index": self.commit_index, "last_applied": self.last_applied,
                "log_length": self._last_index(), "snap_index": self.snap_index,
                "members": sorted(self.members), "learners": sorted(self.learners),
                "config_index": self.config_index, "ready": self.is_ready()}

    def peer_ages(self):
        now = time.monotonic()
        return {p: round(now - t, 2) for p, t in self.ack_time.items()}

    def is_ready(self):
        return (self.role == "leader" and self.noop_index is not None
                and self.commit_index >= self.noop_index)

    def has_recent_quorum(self, window):
        if self.role != "leader":
            return False
        now = time.monotonic()
        fresh = sum(1 for p in self._voters() if now - self.ack_time.get(p, -1e9) <= window)
        return (1 if self._is_voter() else 0) + fresh >= self._majority()


    def _become_follower(self, term):
        if term > self.term:
            self.term = term
            self.voted_for = None
            self.leader_id = None
            self._save()
        if self.role != "follower":
            self.log.info("term %d: %s -> follower", self.term, self.role)
            self._set_role("follower")
            self._reset_timer()

    async def run(self):
        self.wakeup = asyncio.Event()
        if self.snap_index and self.restore_fn is not None:
            self.restore_fn(self.snap_state)
            self.log.info("restored state from snapshot at index %d", self.snap_index)
        self._reset_timer()
        self.log.info("term %d: start as follower (voters: %s)", self.term,
                      sorted(self.members) or "none, waiting to be added")
        while True:
            if self.role == "leader":
                for peer in self._targets():
                    self._spawn(self._replicate(peer))
                try:
                    await asyncio.wait_for(self.wakeup.wait(), HEARTBEAT_INTERVAL)
                except asyncio.TimeoutError:
                    pass
                self.wakeup.clear()
                await asyncio.sleep(BATCH_DELAY)
            else:
                if asyncio.get_running_loop().time() >= self.deadline:
                    self._start_election()
                await asyncio.sleep(0.05)


    def _start_election(self):
        self._reset_timer()
        if not self._is_voter():
            return
        if not self._voters():
            self._run_election()
            return
        self._spawn(self._pre_vote_round())

    async def _pre_vote_round(self):
        term = self.term
        started = time.monotonic()
        last_index, last_term = self._last()
        message = {"term": term + 1, "candidate": self.node_id,
                   "last_index": last_index, "last_term": last_term}
        grants = 1
        pending = {asyncio.ensure_future(self.send(p, "pre_vote", message)) for p in self._voters()}
        try:
            while pending and grants < self._majority():
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for t in done:
                    reply = t.result() if t.exception() is None else None
                    if reply is None:
                        continue
                    if reply["term"] > self.term:
                        self._become_follower(reply["term"])
                        return
                    grants += bool(reply["granted"])
        finally:
            for t in pending:
                t.cancel()
        if grants < self._majority():
            self.log.info("term %d: pre-vote failed (%d of %d), staying put", term, grants,
                          len(self.members))
            return
        if self.role == "leader" or self.term != term or self.last_contact > started:
            return
        self._run_election()

    def _run_election(self):
        self._set_role("candidate")
        self.term += 1
        self.voted_for = self.node_id
        self.leader_id = None
        self._save()
        self._reset_timer()
        self.log.info("term %d: timeout -> candidate", self.term)
        if not self._voters():
            self.log.info("term %d: LEADER (votes: %s)", self.term, [self.node_id])
            self._become_leader()
            return
        votes = {self.node_id}
        for peer in self._voters():
            self._spawn(self._ask_vote(peer, self.term, votes))

    async def _ask_vote(self, peer, term, votes):
        last_index, last_term = self._last()
        message = {"term": term, "candidate": self.node_id,
                   "last_index": last_index, "last_term": last_term}
        reply = await self.send(peer, "request_vote", message)
        if reply is None:
            return
        if reply["term"] > self.term:
            self._become_follower(reply["term"])
            return
        if self.role != "candidate" or self.term != term:
            return
        if reply["granted"]:
            votes.add(peer)
            if len(votes) >= self._majority():
                self.log.info("term %d: LEADER (votes: %s)", term, sorted(votes))
                self._become_leader()

    def _become_leader(self):
        self.leader_id = self.node_id
        self.learners = {}
        self.next_index = {}
        self.match_index = {}
        self.ack_time = {}
        self.inflight = set()
        self._set_role("leader")
        self._sync_progress()
        self.noop_index = self.propose(None)


    def propose(self, command):
        if self.role != "leader":
            return None
        self.entries.append({"term": self.term, "command": command})
        if is_config(command):
            self._refresh_config()
        self._save()
        if not self._voters():
            self._advance_commit()
        self._kick()
        return self._last_index()

    async def _replicate(self, peer, force=False):
        if self.role != "leader":
            return None
        if not force:
            if peer in self.inflight:
                return None
            self.inflight.add(peer)
        try:
            return await self._exchange(peer)
        finally:
            if not force:
                self.inflight.discard(peer)

    async def _exchange(self, peer):
        if peer not in self.next_index:
            return None
        term = self.term
        if self.next_index[peer] <= self.snap_index:
            return await self._send_snapshot(peer)
        prev_index = self.next_index[peer] - 1
        entries = self.entries[prev_index - self.snap_index:]
        message = {"term": term, "leader": self.node_id,
                   "prev_index": prev_index,
                   "prev_term": self._term_at(prev_index),
                   "entries": entries, "commit": self.commit_index}
        reply = await self.send(peer, "append_entries", message)
        if reply is None:
            return None
        if reply["term"] > self.term:
            self._become_follower(reply["term"])
            return False
        if self.role != "leader" or self.term != term or peer not in self.match_index:
            return False
        self.ack_time[peer] = time.monotonic()
        if reply["success"]:
            match = prev_index + len(entries)
            self.match_index[peer] = max(self.match_index[peer], match)
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
            if peer in self.next_index and self.next_index[peer] <= self._last_index():
                self._kick()
        else:
            if reply["log_length"] < self.match_index[peer]:
                self.match_index[peer] = reply["log_length"]
            back = min(prev_index, reply["log_length"] + 1)
            self.next_index[peer] = max(self.match_index[peer] + 1, back)
            self._kick()
        return True

    async def _send_snapshot(self, peer):
        term = self.term
        message = {"term": term, "leader": self.node_id, "snap_index": self.snap_index,
                   "snap_term": self.snap_term, "state": self.snap_state,
                   "config": self.snap_config if self.snap_config is not None else self.bootstrap}
        self.log.info("term %d: %s is behind the snapshot, sending state at index %d",
                      term, peer, self.snap_index)
        reply = await self.send(peer, "install_snapshot", message)
        if reply is None:
            return None
        if reply["term"] > self.term:
            self._become_follower(reply["term"])
            return False
        if self.role != "leader" or self.term != term or peer not in self.match_index:
            return False
        self.ack_time[peer] = time.monotonic()
        if reply["success"]:
            self.match_index[peer] = max(self.match_index[peer], message["snap_index"])
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
            self._kick()
        return True

    async def confirm_leadership(self, timeout=1.0):
        if self.role != "leader":
            return False
        term = self.term
        need = self._majority()
        acks = 1 if self._is_voter() else 0
        if acks >= need:
            return True
        pending = {asyncio.ensure_future(self._replicate(p, force=True)) for p in self._voters()}
        deadline = time.monotonic() + timeout
        try:
            while pending:
                left = deadline - time.monotonic()
                if left <= 0:
                    return False
                done, pending = await asyncio.wait(
                    pending, timeout=left, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    return False
                if self.role != "leader" or self.term != term:
                    return False
                acks += sum(1 for t in done if t.exception() is None and t.result() is True)
                if acks >= need:
                    return True
            return False
        finally:
            for t in pending:
                t.cancel()

    def _advance_commit(self):
        voters = self._voters()
        for index in range(self._last_index(), self.commit_index, -1):
            # only entries of the current term are committed by counting
            if self._term_at(index) != self.term:
                break
            copies = (1 if self._is_voter() else 0) + sum(
                self.match_index.get(p, 0) >= index for p in voters)
            if copies >= self._majority():
                self._commit(index)
                break

    def _commit(self, index):
        self.commit_index = index
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self._entry(self.last_applied)["command"]
            if command is not None and not is_config(command):
                self.apply(self.last_applied, command)
        if self.role == "leader" and not self._is_voter() and self.commit_index >= self.config_index:
            self.log.info("term %d: this node is no longer in the configuration, stepping down",
                          self.term)
            self.leader_id = None
            self._become_follower(self.term)
        if self.snapshot_fn is not None and self.last_applied - self.snap_index >= SNAPSHOT_EVERY:
            self._compact()

    def _compact(self):
        index = self.last_applied
        term = self._term_at(index)
        config = self._config_upto(index)
        state = self.snapshot_fn()
        self.entries = self.entries[index - self.snap_index:]
        self.snap_index, self.snap_term, self.snap_state, self.snap_config = index, term, state, config
        self._save()
        self.log.info("log compacted: snapshot at index %d, %d entries kept", index, len(self.entries))


    async def _wait_commit(self, index, term, deadline):
        while self.commit_index < index:
            if self.role != "leader" or self.term != term or time.monotonic() > deadline:
                return False
            await asyncio.sleep(0.05)
        return True

    def _change_refusal(self):
        if self.role != "leader":
            return {"ok": False, "error": "not_leader"}
        if not self.is_ready():
            return {"ok": False, "error": "not_ready"}
        if self.config_index > self.commit_index:
            return {"ok": False, "error": "change_in_progress"}
        return None

    async def add_server(self, node_id, url, timeout=30.0):
        refusal = self._change_refusal()
        if refusal:
            return refusal
        if node_id in self.members:
            same = self.members[node_id] == url
            return {"ok": same, "already": True} if same else {"ok": False, "error": "id_in_use"}
        term, deadline = self.term, time.monotonic() + timeout
        self.learners[node_id] = url
        self._publish_addresses()
        self._sync_progress()
        self._kick()
        self.log.info("term %d: adding %s as learner, catching it up", term, node_id)
        while self.match_index.get(node_id, 0) < self.commit_index:
            if self.role != "leader" or self.term != term or time.monotonic() > deadline:
                self.learners.pop(node_id, None)
                self._sync_progress()
                return {"ok": False, "error": "catch_up_failed"}
            self._kick()
            await asyncio.sleep(0.1)
        members = {**self.members, node_id: url}
        index = self.propose_config(members)
        if not await self._wait_commit(index, term, deadline):
            return {"ok": False, "error": "commit_timeout", "outcome": "unknown"}
        self.log.info("term %d: %s is now a voter (%d voters)", term, node_id, len(self.members))
        return {"ok": True, "members": sorted(self.members), "index": index}

    async def remove_server(self, node_id, timeout=30.0):
        refusal = self._change_refusal()
        if refusal:
            return refusal
        if node_id not in self.members:
            return {"ok": True, "already": True}
        if len(self.members) <= 1:
            return {"ok": False, "error": "last_member"}
        term, deadline = self.term, time.monotonic() + timeout
        url = self.members[node_id]
        if node_id != self.node_id:
            self.learners[node_id] = url
        members = {m: u for m, u in self.members.items() if m != node_id}
        index = self.propose_config(members)
        ok = await self._wait_commit(index, term, deadline)
        if node_id != self.node_id:
            end = time.monotonic() + 5
            while self.match_index.get(node_id, 0) < index and time.monotonic() < end:
                self._kick()
                await asyncio.sleep(0.1)
            self.learners.pop(node_id, None)
            self._sync_progress()
        if not ok:
            return {"ok": False, "error": "commit_timeout", "outcome": "unknown"}
        self.log.info("term %d: %s removed (%d voters left)", term, node_id, len(self.members))
        return {"ok": True, "members": sorted(self.members), "index": index}

    def propose_config(self, members):
        return self.propose({"raft": CONFIG, "members": dict(members)})



    async def on_request_vote(self, message):
        if self.members and message["candidate"] not in self.members:
            return {"term": self.term, "granted": False}
        if message["term"] > self.term:
            self._become_follower(message["term"])
        last_index, last_term = self._last()
        up_to_date = (message["last_term"], message["last_index"]) >= (
            last_term, last_index)
        granted = (
            message["term"] == self.term
            and self.voted_for in (None, message["candidate"])
            and up_to_date
        )
        if granted:
            self.voted_for = message["candidate"]
            self._save()
            self._reset_timer()
            self.log.info("term %d: voted for %s", self.term, self.voted_for)
        return {"term": self.term, "granted": granted}

    async def on_pre_vote(self, message):
        if self.members and message["candidate"] not in self.members:
            return {"term": self.term, "granted": False}
        last_index, last_term = self._last()
        up_to_date = (message["last_term"], message["last_index"]) >= (last_term, last_index)
        heard_leader = time.monotonic() - self.last_contact < STICKY_WINDOW
        leading = self.role == "leader" and self.has_recent_quorum(STICKY_WINDOW)
        granted = (message["term"] > self.term and up_to_date
                   and not heard_leader and not leading)
        return {"term": self.term, "granted": granted}

    async def on_append_entries(self, message):
        if message["term"] < self.term:
            return self._append_reply(False)
        self.last_contact = time.monotonic()
        self._become_follower(message["term"])
        self._reset_timer()
        if self.leader_id != message["leader"]:
            self.leader_id = message["leader"]
            self.log.info("term %d: following leader %s", self.term, self.leader_id)

        prev_index = message["prev_index"]
        entries = message["entries"]
        if prev_index < self.snap_index:
            entries = entries[self.snap_index - prev_index:]
            prev_index = self.snap_index
        elif (prev_index > self._last_index()
                or self._term_at(prev_index) != message["prev_term"]):
            return self._append_reply(False)

        changed = False
        for index, entry in enumerate(entries, prev_index + 1):
            if index <= self._last_index():
                if self._term_at(index) == entry["term"]:
                    continue
                del self.entries[index - self.snap_index - 1:]
            self.entries.append(entry)
            changed = True
        if changed:
            self._refresh_config()
            self._save()
            self.log.info("log length is now %d", self._last_index())

        verified = prev_index + len(entries)
        if min(message["commit"], verified) > self.commit_index:
            self._commit(min(message["commit"], verified))
        return self._append_reply(True)

    async def on_install_snapshot(self, message):
        if message["term"] < self.term:
            return self._append_reply(False)
        self.last_contact = time.monotonic()
        self._become_follower(message["term"])
        self._reset_timer()
        self.leader_id = message["leader"]
        index, term = message["snap_index"], message["snap_term"]
        if index <= self.commit_index:
            return self._append_reply(True)
        if index <= self._last_index() and self._term_at(index) == term:
            self.entries = self.entries[index - self.snap_index:]
        else:
            self.entries = []
        self.snap_index, self.snap_term = index, term
        self.snap_state, self.snap_config = message["state"], message["config"]
        self.commit_index = self.last_applied = index
        if self.restore_fn is not None:
            self.restore_fn(message["state"])
        self._refresh_config()
        self._save()
        self.log.info("term %d: installed snapshot at index %d from %s", self.term, index,
                      message["leader"])
        return self._append_reply(True)

    def _append_reply(self, success):
        return {"term": self.term, "success": success, "log_length": self._last_index()}
