"""python test_replication.py"""
import json
import shutil
import subprocess
import sys
import time
import urllib.request

PORTS = {"n1": 5001, "n2": 5002, "n3": 5003}
procs = {}


def start(node_id):
    out = open(f"{node_id}.log", "a")
    procs[node_id] = subprocess.Popen(
        [sys.executable, "node.py", "--id", node_id], stderr=out)


def stop(node_id):
    procs.pop(node_id).kill()
    time.sleep(0.5)


def propose(command):
    for node_id in list(procs):
        request = urllib.request.Request(
            f"http://127.0.0.1:{PORTS[node_id]}/propose",
            json.dumps({"command": command}).encode(),
            {"Content-Type": "application/json"})
        reply = json.load(urllib.request.urlopen(request, timeout=3))
        if reply["accepted"]:
            return node_id
    raise AssertionError("no leader")


def applied(node_id, command):
    with open(f"{node_id}.log") as f:
        return any(line.rstrip().endswith(": " + command) and "applied" in line
                   for line in f)


shutil.rmtree("data", ignore_errors=True)
for n in PORTS:
    open(f"{n}.log", "w").close()
try:
    for n in PORTS:
        start(n)
    time.sleep(6)
    leader = propose("A")
    time.sleep(1)
    assert all(applied(n, "A") for n in PORTS)
    print("PASS replicate to all")

    follower = next(n for n in PORTS if n != leader)
    stop(follower)
    propose("B")
    time.sleep(1)
    start(follower)
    time.sleep(3)
    assert applied(follower, "B")
    print("PASS restarted follower catches up")

    stop(leader)
    time.sleep(7)
    propose("C")
    time.sleep(1)
    assert all(applied(n, "C") for n in procs)
    print("PASS new leader continues")

    others = list(procs)
    new_leader = propose("D")
    time.sleep(1)
    stop(next(n for n in others if n != new_leader))
    propose("E")
    time.sleep(2)
    assert not applied(new_leader, "E")
    print("PASS no commit without majority")
finally:
    for p in procs.values():
        p.kill()
