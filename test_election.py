import re
import shutil
import subprocess
import sys
import time

shutil.rmtree("data", ignore_errors=True)


def start(node_id):
    out = open(f"{node_id}.log", "a")
    return subprocess.Popen([sys.executable, "node.py", "--id", node_id], stderr=out)


def leaders():
    found = []
    for node_id in procs:
        with open(f"{node_id}.log") as f:
            found += [(int(t), node_id) for t in re.findall(r"term (\d+): LEADER", f.read())]
    return sorted(found)


for n in ("n1", "n2", "n3"):
    open(f"{n}.log", "w").close()
procs = {n: start(n) for n in ("n1", "n2", "n3")}
try:
    time.sleep(6)
    first_term, first = leaders()[-1]
    print("first leader:", first, "term", first_term)
    procs[first].kill()
    procs[first].wait()
    time.sleep(7)
    second_term, second = leaders()[-1]
    print("new leader:", second, "term", second_term)
    assert second != first and second_term > first_term
    procs[first] = start(first)
    time.sleep(5)
    assert leaders()[-1] == (second_term, second), "returning node disturbed the leader"
    terms = [t for t, _ in leaders()]
    assert len(terms) == len(set(terms)), "two leaders in one term"
    print("PASS")
finally:
    for p in procs.values():
        p.kill()
