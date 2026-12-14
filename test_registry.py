
import json
import os
import secrets
import shutil
import subprocess
import sys
import time

from client import RegistryClient, RegistryError, post_json
from cluster import load_cluster, urls
import auth

CONFIG = "config.json"
URLS = urls(load_cluster(CONFIG))
SECRETS_FILE = "test_secrets.json"

TEST_SECRETS = {
    "cluster_key": secrets.token_hex(32),
    "keys": {
        "test-client": {
            "key": secrets.token_hex(32),
            "admin": False
        },
        "test-admin": {
            "key": secrets.token_hex(32),
            "admin": True
        }
    }
}

procs = {}


def write_secrets():
    with open(SECRETS_FILE, "w") as f:
        json.dump(TEST_SECRETS, f, indent=2)
    if os.name == "posix":
        os.chmod(SECRETS_FILE, 0o600)


def start(nid):
    with open(f"{nid}.log", "a") as out:
        procs[nid] = subprocess.Popen(
            [
                sys.executable, "node.py",
                "--id", nid,
                "--config", CONFIG,
                "--faults",
                "--secrets", SECRETS_FILE
            ],
            stdout=subprocess.DEVNULL,
            stderr=out
        )


def stop(nid):
    p = procs.pop(nid)
    p.terminate()
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def admin_post(nid, path, body=None, timeout=2):
    key = TEST_SECRETS["keys"]["test-admin"]["key"]
    return post_json(
        URLS[nid],
        path,
        body or {},
        timeout=timeout,
        key_id="test-admin",
        key=key
    )


def status(nid, timeout=1.0):
    try:
        return admin_post(nid, "status", timeout=timeout)
    except Exception:
        return None


def dump(nid):
    return admin_post(nid, "dump")


def wait_leader(timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        best = None
        for nid in list(procs):
            s = status(nid)
            if s and s["role"] == "leader" and s["ready"] and (
                best is None or s["term"] > best[1]
            ):
                best = (nid, s["term"])
        if best:
            return best
        time.sleep(0.3)
    raise AssertionError("no leader elected")


def wait_leader_not(old, timeout=25):
    end = time.time() + timeout
    while time.time() < end:
        nid, term = wait_leader()
        if nid != old:
            return nid, term
        time.sleep(0.3)
    raise AssertionError("no new leader while the old one is cut off")


def converged(timeout=8):
    end = time.time() + timeout
    seen = None
    while time.time() < end:
        seen = {n: status(n) for n in procs}
        if all(seen.values()):
            marks = {
                (s["last_applied"], s["digest"])
                for s in seen.values()
            }
            if len(marks) == 1:
                return seen
        time.sleep(0.3)
    raise AssertionError(f"replicas did not converge: {seen}")


def names_on(nid):
    return set(dump(nid)["table"])


def client(nodes=None, **kw):
    key = TEST_SECRETS["keys"]["test-client"]["key"]
    return RegistryClient(
        [URLS[n] for n in (nodes or URLS)],
        key_id="test-client",
        key=key,
        **kw
    )


def addrs(reply):
    return [i["addr"] for i in reply["instances"]]


def test_registry_basics():
    leader, term = wait_leader()
    c = client()

    for name, addr in (
        ("payment", "10.0.0.1:9000"),
        ("payment", "10.0.0.2:9000"),
        ("payment-v2", "10.0.0.1:9000"),
        ("shop", "10.0.0.3:8080")
    ):
        assert c.register(name, addr, ttl=60)["ok"]

    r = c.lookup("payment")
    assert addrs(r) == ["10.0.0.1:9000", "10.0.0.2:9000"] and not r["stale"], r
    assert addrs(c.lookup("payment-v2")) == ["10.0.0.1:9000"]

    first, second = (
        addrs(c.lookup("payment", one=True))[0]
        for _ in range(2)
    )
    assert first != second, "one=true should rotate over the instances"

    assert c.lookup("nothing")["found"] is False
    assert c.register("Bad Name", "10.0.0.1:1")["error"] == "bad_request"
    assert c.list_names()["names"] == {
        "payment": 2,
        "payment-v2": 1,
        "shop": 1
    }

    print("PASS register and lookup, one name with several addresses and back")

    seen = converged()
    assert {s["names"] for s in seen.values()} == {3}
    print("PASS all three replicas hold the identical table (same digest)")

    follower = next(n for n in procs if n != leader)

    r = admin_post(follower, "lookup", {"name": "payment"})
    assert r["error"] == "not_leader" and r["redirect"] == URLS[leader], r

    r = admin_post(
        follower,
        "lookup",
        {"name": "payment", "stale_ok": True}
    )
    assert (
        r["ok"] and r["stale"] and
        r["served_by"] == follower and
        len(r["instances"]) == 2
    )

    print("PASS follower redirects to the leader; stale_ok is answered locally")

    unauthorized = c.add_node(
        "unauthorized-test",
        "http://127.0.0.1:5999"
    )
    assert unauthorized.get("error") == "unauthorized", unauthorized
    print("PASS ordinary client cannot perform administrative operations")


def test_ttl():
    c = client()

    assert c.register("brief", "10.9.9.9:1", ttl=2)["ok"]
    assert c.lookup("brief")["found"]

    time.sleep(4.5)

    assert not c.lookup("brief")["found"], "silent service should have expired"
    converged()

    assert all(
        "brief" not in names_on(n)
        for n in procs
    )

    assert c.heartbeat("brief", "10.9.9.9:1")["error"] == "unknown_registration"

    print("PASS silent service expires on all replicas; heartbeat then says 'register again'")

    assert c.register("kept", "10.9.9.8:1", ttl=2)["ok"]

    for _ in range(9):
        time.sleep(0.7)
        assert c.heartbeat("kept", "10.9.9.8:1")["ok"]

    assert c.lookup("kept")["found"]
    print("PASS heartbeats keep an entry alive well past its TTL")


def test_leader_crash():
    c = client()

    assert c.register("durable", "10.1.1.1:1", ttl=120)["ok"]
    assert c.register("blink", "10.1.1.2:1", ttl=5)["ok"]

    old, old_term = wait_leader()
    stop(old)

    unknown = 0
    deadline = time.time() + 12

    while time.time() < deadline:
        try:
            r = c.heartbeat(
                "blink",
                "10.1.1.2:1",
                deadline=1.0
            )
            unknown += r.get("error") == "unknown_registration"
        except RegistryError:
            pass
        time.sleep(0.7)

    new, new_term = wait_leader()

    assert new != old and new_term > old_term
    assert c.lookup("durable")["found"], "committed entry lost in failover"
    assert (
        c.lookup("blink")["found"] and unknown == 0
    ), "failover must not wrongly expire live services"

    assert c.register("after", "10.1.1.3:1", ttl=60)["ok"]

    print(
        f"PASS leader {old} killed, {new} took over "
        f"(term {old_term}->{new_term}); "
        "committed entries and live services survived"
    )

    start(old)
    seen = converged(timeout=12)

    assert seen[old]["names"] == seen[new]["names"]
    print("PASS restarted node catches up to an identical table")


def test_no_majority():
    leader, _ = wait_leader()
    followers = [n for n in procs if n != leader]

    survivor = followers[0]

    stop(leader)
    stop(followers[1])
    time.sleep(1)

    c = client([survivor])

    try:
        r = c.register("orphan", "10.2.2.2:1", ttl=60, deadline=4)
        assert not r.get("ok"), f"a write succeeded without a majority: {r}"
    except RegistryError:
        pass

    try:
        r = c.lookup("durable", deadline=3)
        assert not r.get("ok"), f"a linearizable read was served without a majority: {r}"
    except RegistryError:
        pass

    r = c.lookup("durable", stale_ok=True, deadline=3)
    assert r["ok"] and r["stale"] and r["found"]

    print("PASS without a majority: writes and consistent reads refuse, stale_ok still answers")

    start(leader)
    start(followers[1])

    wait_leader()
    c = client()

    assert c.register("orphan2", "10.2.2.3:1", ttl=60)["ok"]
    assert not c.lookup("orphan")["found"]

    converged(timeout=12)
    print("PASS majority back: writes work again, the refused write never appeared")


def test_cut_off_follower_does_not_depose_the_leader():
    leader, term = wait_leader()

    victim = next(n for n in procs if n != leader)

    admin_post(victim, "fault", {"isolate": True})
    time.sleep(9)

    s = status(victim)
    assert (
        s["role"] == "follower" and s["term"] == term
    ), f"cut-off node inflated its term: {s}"

    admin_post(victim, "fault", {"isolate": False})
    time.sleep(3)

    assert wait_leader() == (leader, term), "reconnecting node disturbed a healthy leader"
    assert client().register("calm", "10.4.4.4:1", ttl=60)["ok"]

    converged(timeout=10)
    print("PASS follower cut off for 9 s rejoins without causing an election")


def test_partitioned_leader_cannot_serve_stale_reads():
    old, _ = wait_leader()

    admin_post(old, "fault", {"isolate": True})

    try:
        new, _ = wait_leader_not(old)
        others = [n for n in procs if n != old]

        assert client(others).register(
            "ghost",
            "10.3.3.3:1",
            ttl=60
        )["ok"]

        assert status(old)["role"] == "leader"

        r = admin_post(
            old,
            "lookup",
            {"name": "ghost"},
            timeout=5
        )

        assert not (
            r.get("ok") and not r.get("found")
        ), f"stale read from a deposed leader: {r}"

        assert r.get("error") == "leadership_unconfirmed", r

        r = admin_post(
            old,
            "register",
            {"name": "lost", "addr": "10.3.3.4:1"},
            timeout=6
        )

        assert not r.get("ok"), f"write acknowledged without a majority: {r}"

        r = admin_post(
            old,
            "heartbeat",
            {"name": "payment", "addr": "10.0.0.1:9000"}
        )

        assert r.get("error") in ("no_quorum", "not_leader"), r

        print("PASS partitioned old leader: consistent reads, writes and heartbeats all refused")

    finally:
        admin_post(old, "fault", {"isolate": False})

    time.sleep(2)

    assert status(old)["role"] == "follower"
    converged(timeout=10)

    assert "lost" not in names_on(old) and "ghost" in names_on(old)

    print("PASS after healing the old leader steps down; its unreplicated write is discarded")


def cleanup():
    for p in list(procs.values()):
        p.terminate()
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

    procs.clear()

    if os.path.exists(SECRETS_FILE):
        os.remove(SECRETS_FILE)


def main():
    shutil.rmtree("data", ignore_errors=True)

    for nid in URLS:
        open(f"{nid}.log", "w").close()

    write_secrets()

    try:
        for nid in URLS:
            start(nid)

        test_registry_basics()
        test_ttl()
        test_leader_crash()
        test_no_majority()
        test_cut_off_follower_does_not_depose_the_leader()
        test_partitioned_leader_cannot_serve_stale_reads()

        print("PASS all")

    finally:
        cleanup()


if __name__ == "__main__":
    main()
