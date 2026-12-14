
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time

NODES = ("n1", "n2", "n3")
SECRETS_FILE = "test_secrets.json"

procs = {}
logs = {}

TEST_SECRETS = {
    "cluster_key": secrets.token_hex(32),
    "keys": {
        "test-admin": {
            "key": secrets.token_hex(32),
            "admin": True
        }
    }
}


def write_secrets():
    with open(SECRETS_FILE, "w") as f:
        json.dump(TEST_SECRETS, f, indent=2)
    if os.name == "posix":
        os.chmod(SECRETS_FILE, 0o600)


def start(node_id):
    logs[node_id] = open(f"{node_id}.log", "a")
    return subprocess.Popen(
        [
            sys.executable,
            "node.py",
            "--id", node_id,
            "--secrets", SECRETS_FILE
        ],
        stdout=subprocess.DEVNULL,
        stderr=logs[node_id]
    )


def leaders():
    found = []
    for node_id in procs:
        with open(f"{node_id}.log") as f:
            found += [
                (int(t), node_id)
                for t in re.findall(r"term (\d+): LEADER", f.read())
            ]
    return sorted(found)


def cleanup():
    for p in procs.values():
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    for f in logs.values():
        f.close()

    if os.path.exists(SECRETS_FILE):
        os.remove(SECRETS_FILE)


def main():
    shutil.rmtree("data", ignore_errors=True)

    for n in NODES:
        open(f"{n}.log", "w").close()

    write_secrets()

    try:
        for n in NODES:
            procs[n] = start(n)

        time.sleep(6)

        first_term, first = leaders()[-1]
        print("first leader:", first, "term", first_term)

        procs[first].terminate()
        procs[first].wait()
        time.sleep(7)

        second_term, second = leaders()[-1]
        print("new leader:", second, "term", second_term)

        assert second != first and second_term > first_term

        procs[first] = start(first)
        time.sleep(5)

        assert leaders()[-1] == (second_term, second), (
            "returning node disturbed the leader"
        )

        terms = [t for t, _ in leaders()]
        assert len(terms) == len(set(terms)), "two leaders in one term"

        print("PASS")

    finally:
        cleanup()


if __name__ == "__main__":
    main()
