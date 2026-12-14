import json
import os
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request

import auth

PORTS = {"n1": 5001, "n2": 5002, "n3": 5003}
procs = {}
logs = {}

SECRETS_FILE = "test_secrets.json"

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
    procs[node_id] = subprocess.Popen(
        [
            sys.executable,
            "node.py",
            "--id", node_id,
            "--faults",
            "--secrets", SECRETS_FILE
        ],
        stdout=subprocess.DEVNULL,
        stderr=logs[node_id]
    )


def stop(node_id):
    p = procs.pop(node_id)
    p.terminate()
    try:
        p.wait(timeout=3)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def propose(command):
    key = TEST_SECRETS["keys"]["test-admin"]["key"]

    for node_id in list(procs):
        try:
            body = {"command": command}

            signed_body = auth.sign(
                "test-admin",
                key,
                "propose",
                body
            )
            request = urllib.request.Request(
                f"http://127.0.0.1:{PORTS[node_id]}/propose",
                json.dumps(signed_body).encode(),
                {"Content-Type": "application/json"}
            )

            with urllib.request.urlopen(request, timeout=3) as response:
                reply = json.load(response)

            if reply["accepted"]:
                return node_id

        except (OSError, urllib.error.URLError, TimeoutError):
            continue

    raise AssertionError("no leader accepted the proposal")


def applied(node_id, command):
    with open(f"{node_id}.log") as f:
        return any(
            line.rstrip().endswith(": " + command) and "applied" in line
            for line in f
        )


def cleanup():
    for node_id in list(procs):
        stop(node_id)

    for f in logs.values():
        f.close()

    logs.clear()

    if os.path.exists(SECRETS_FILE):
        os.remove(SECRETS_FILE)


def main():
    shutil.rmtree("data", ignore_errors=True)

    for n in PORTS:
        open(f"{n}.log", "w").close()

    write_secrets()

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

        print("PASS all replication tests")

    finally:
        cleanup()


if __name__ == "__main__":
    main()
