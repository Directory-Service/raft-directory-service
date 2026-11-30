import asyncio
import json
import logging
import os
import random

HEARTBEAT_INTERVAL = 0.3
ELECTION_TIMEOUT = (1.5, 3.0)  # randomized per election to avoid split votes


class Raft:
    def __init__(self, node_id, peers, send, apply, data_dir="data"):
        self.node_id = node_id
        self.peers = peers
        self.send = send
        self.apply = apply
        self.path = os.path.join(data_dir, f"{node_id}.json")
        os.makedirs(data_dir, exist_ok=True)
        self.log = logging.getLogger(node_id)

        self.role = "follower"
        self.term = 0
        self.voted_for = None
        self.entries = []  # Raft log, 1-based index
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.next_index = {}
        self.match_index = {}
        self.deadline = 0.0
        self.tasks = set()
        self._load()

    def _load(self):
        if os.path.exists(self.path):
            with open(self.path) as f:
                saved = json.load(f)
            self.term = saved["term"]
            self.voted_for = saved["voted_for"]
            self.entries = saved.get("entries", [])

    def _save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            state = {"term": self.term, "voted_for": self.voted_for,
                     "entries": self.entries}
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)  # atomic replace

    def _last(self):
        return len(self.entries), self._term_at(len(self.entries))

    def _term_at(self, index):
        return self.entries[index - 1]["term"] if index > 0 else 0

    def _reset_timer(self):
        now = asyncio.get_running_loop().time()
        self.deadline = now + random.uniform(*ELECTION_TIMEOUT)

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _become_follower(self, term):
        if term > self.term:
            self.term = term
            self.voted_for = None
            self.leader_id = None
            self._save()
        if self.role != "follower":
            self.log.info("term %d: %s -> follower", self.term, self.role)
            self.role = "follower"
            self._reset_timer()

    async def run(self):
        self._reset_timer()
        self.log.info("term %d: start as follower", self.term)
        while True:
            if self.role == "leader":
                for peer in self.peers:
                    self._spawn(self._replicate(peer))
                await asyncio.sleep(HEARTBEAT_INTERVAL)
            else:
                if asyncio.get_running_loop().time() >= self.deadline:
                    self._start_election()
                await asyncio.sleep(0.05)

    def _start_election(self):
        self.role = "candidate"
        self.term += 1
        self.voted_for = self.node_id
        self.leader_id = None
        self._save()
        self._reset_timer()
        self.log.info("term %d: timeout -> candidate", self.term)
        votes = {self.node_id}
        for peer in self.peers:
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
        # ignore stale votes
        if self.role != "candidate" or self.term != term:
            return
        if reply["granted"]:
            votes.add(peer)
            cluster_size = len(self.peers) + 1
            if len(votes) > cluster_size // 2:
                self.log.info("term %d: LEADER (votes: %s)", term, sorted(votes))
                self._become_leader()

    def _become_leader(self):
        self.role = "leader"
        self.leader_id = self.node_id
        self.next_index = {p: len(self.entries) + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        # no-op: lets the new leader commit entries from older terms
        self.propose(None)

    def propose(self, command):
        if self.role != "leader":
            return None
        self.entries.append({"term": self.term, "command": command})
        self._save()
        return len(self.entries)

    async def _replicate(self, peer):
        if self.role != "leader":
            return
        term = self.term
        prev_index = self.next_index[peer] - 1
        entries = self.entries[prev_index:]
        message = {"term": term, "leader": self.node_id,
                   "prev_index": prev_index,
                   "prev_term": self._term_at(prev_index),
                   "entries": entries, "commit": self.commit_index}
        reply = await self.send(peer, "append_entries", message)
        if reply is None:
            return
        if reply["term"] > self.term:
            self._become_follower(reply["term"])
            return
        if self.role != "leader" or self.term != term:
            return
        if reply["success"]:
            match = prev_index + len(entries)
            self.match_index[peer] = max(self.match_index[peer], match)
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
        else:
            back = min(prev_index, reply["log_length"] + 1)
            self.next_index[peer] = max(self.match_index[peer] + 1, back)

    def _advance_commit(self):
        cluster_size = len(self.peers) + 1
        for index in range(len(self.entries), self.commit_index, -1):
            # only entries of the current term are committed by counting
            if self._term_at(index) != self.term:
                break
            copies = 1 + sum(m >= index for m in self.match_index.values())
            if copies > cluster_size // 2:
                self._commit(index)
                break

    def _commit(self, index):
        self.commit_index = index
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.entries[self.last_applied - 1]["command"]
            if command is not None:
                self.apply(self.last_applied, command)

    async def on_request_vote(self, message):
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
            self._save()  # persist before replying
            self._reset_timer()
            self.log.info("term %d: voted for %s", self.term, self.voted_for)
        return {"term": self.term, "granted": granted}

    async def on_append_entries(self, message):
        if message["term"] < self.term:
            return self._append_reply(False)
        self._become_follower(message["term"])
        self._reset_timer()
        if self.leader_id != message["leader"]:
            self.leader_id = message["leader"]
            self.log.info("term %d: following leader %s", self.term, self.leader_id)

        prev_index = message["prev_index"]
        if (prev_index > len(self.entries)
                or self._term_at(prev_index) != message["prev_term"]):
            return self._append_reply(False)

        changed = False
        for index, entry in enumerate(message["entries"], prev_index + 1):
            if index <= len(self.entries):
                if self._term_at(index) == entry["term"]:
                    continue
                del self.entries[index - 1:]  # drop conflicting suffix
            self.entries.append(entry)
            changed = True
        if changed:
            self._save()  # persist before replying
            self.log.info("log length is now %d", len(self.entries))

        verified = prev_index + len(message["entries"])
        if min(message["commit"], verified) > self.commit_index:
            self._commit(min(message["commit"], verified))
        return self._append_reply(True)

    def _append_reply(self, success):
        return {"term": self.term, "success": success,
                "log_length": len(self.entries)}
