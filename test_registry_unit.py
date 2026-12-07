import random
import time
from registry import Registery
import registry as Reg


class FakeRaft:
    role = "follower"
    leader_id = None
    term = 1
    commit_index = 0


def machine():
    m = Registry("nX", {})
    m.attach(FakeRaft())
    return m


def cmd(op, name, addr, **kw):
    return {"op": op, "cid": f"{op}-{random.random()}", "name": name, "addr": addr, **kw}


def reg_cmd(name, addr, ttl=10.0, meta=None):
    return cmd("register", name, addr, ttl=ttl, meta=meta or {})


def run(m, commands, start=1):
    for i, c in enumerate(commands, start):
        m.apply(i, c)


def test_one_name_many_addresses_and_back():
    m = machine()
    run(m, [reg_cmd("payment", "10.0.0.1:9000"), reg_cmd("payment", "10.0.0.2:9000"),
            reg_cmd("payment-v2", "10.0.0.1:9000")])
    assert sorted(m.table["payment"]) == ["10.0.0.1:9000", "10.0.0.2:9000"]
    assert list(m.table["payment-v2"]) == ["10.0.0.1:9000"]
    print("PASS n-to-n data model")


def test_reregister_replaces_and_gets_new_rid():
    m = machine()
    run(m, [reg_cmd("a", "h:1", meta={"v": 1}), reg_cmd("a", "h:1", ttl=20.0, meta={"v": 2})])
    entry = m.table["a"]["h:1"]
    assert entry["rid"] == 2 and entry["ttl"] == 20.0 and entry["meta"] == {"v": 2}
    print("PASS re-register replaces the entry")


def test_stale_expire_is_ignored():
    m = machine()
    run(m, [reg_cmd("a", "h:1"), cmd("expire", "a", "h:1", rid=1)])
    assert "a" not in m.table
    m = machine()
    run(m, [reg_cmd("a", "h:1"), reg_cmd("a", "h:1"), cmd("expire", "a", "h:1", rid=1)])
    assert "h:1" in m.table["a"]
    print("PASS stale expire cannot delete a fresh registration")


def test_expire_and_deregister_of_unknown_are_harmless():
    m = machine()
    run(m, [cmd("expire", "ghost", "h:1", rid=7), cmd("deregister", "ghost", "h:1")])
    assert m.table == {}
    print("PASS operations on missing entries are no-ops")


def test_instance_cap_is_part_of_the_state_machine():
    m = machine()
    run(m, [reg_cmd("big", f"h:{i + 1}") for i in range(reg.MAX_INSTANCES + 5)])
    assert len(m.table["big"]) == reg.MAX_INSTANCES
    run(m, [reg_cmd("big", "h:1", ttl=99.0)], start=1000)
    assert m.table["big"]["h:1"]["ttl"] == 99.0
    print("PASS instance cap")


def test_replicas_converge_regardless_of_timing():
    rng = random.Random(7)
    log = []
    for _ in range(400):
        name = rng.choice(["a", "b", "c"])
        addr = f"h:{rng.randint(1, 6)}"
        roll = rng.random()
        if roll < 0.55:
            log.append(reg_cmd(name, addr, ttl=rng.choice([2.0, 10.0]), meta={"k": rng.randint(0, 3)}))
        elif roll < 0.8:
            log.append(cmd("deregister", name, addr))
        else:
            log.append(cmd("expire", name, addr, rid=rng.randint(1, len(log) + 1)))
    one, two = machine(), machine()
    run(one, log)
    for i, c in enumerate(log, 1):
        if i % 50 == 0:
            time.sleep(0.01)
        two.apply(i, c)
    assert one.digest() == two.digest()
    print("PASS 400 random commands: identical digests")


def test_foreign_commands_are_ignored():
    m = machine()
    run(m, ["hello", None, {"op": "nonsense"}, 42])
    assert m.table == {}
    print("PASS raw /propose commands do not disturb the table")


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
    print("PASS all")