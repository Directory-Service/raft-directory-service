# Replicated Service Directory (Raft)

## Progress (as of 30 Nov)

| Item | Status |
|---|---|
| Node communication (HTTP + JSON) | Done |
| Leader election | Done, verified on 3 VMs |
| Log replication and commit | Done, verified on 3 VMs, including a late node catching up |
| register, lookup, heartbeat, TTL expiry | To do |
| Scaling demo (3 to 5 nodes), latency and throughput measurement | To do |
| Final report, video or demo | To do |

Notes:
- The automated tests (election, replication, no commit without a majority) passed in a Linux environment. They have not been run on Windows.
- There is no authentication yet. Stop the nodes after testing.
- Hook points for the registry: submit a command with `raft.propose(command)` and handle committed commands in `apply(index, command)` in `node.py`.

## Files

| File | Role |
|---|---|
| `raft.py` | Consensus: election, log replication, commit |
| `transport.py` | Sending and receiving messages |
| `node.py` | Entry point that connects the two |
| `config.json` | Node addresses for local runs |
| `config.vm.json` | Node addresses for the VMs |
| `test_election.py`, `test_replication.py` | Local failure tests |
| `requirements.txt` | Python dependencies |

## Run locally

Open three terminals and use the ids `n1`, `n2`, `n3`.

```bash
pip install -r requirements.txt
python node.py --id n1
```

Tests (stop any running local nodes first; the tests delete the local `data/` folder):

```bash
python test_election.py
python test_replication.py
```

## Run on the VMs

Replace `USERNAME` with your university username.

### 1. Copy the files

From the project folder on your own computer:

```bash
ssh USERNAME@melkki.cs.helsinki.fi "mkdir -p svcdir"
scp node.py raft.py transport.py config.vm.json requirements.txt USERNAME@melkki.cs.helsinki.fi:svcdir/
```

Then on melkki:

```bash
for h in svm-11 svm-11-2 svm-11-3; do
  ssh $h.cs.helsinki.fi 'mkdir -p ~/svcdir'
  scp ~/svcdir/* $h.cs.helsinki.fi:svcdir/
done
```

### 2. Start the nodes

Open three terminals. In each one, log in to melkki and then to one VM (for example `ssh svm-11.cs.helsinki.fi`).

```bash
cd ~/svcdir
python3 -m venv .venv              # first time only
source .venv/bin/activate          # every new terminal
pip install -r requirements.txt    # first time only
python node.py --id n1 --config config.vm.json
```

The id must match the VM, otherwise messages are rejected with `wrong target`.

| VM | id |
|---|---|
| svm-11 | `n1` |
| svm-11-2 | `n2` |
| svm-11-3 | `n3` |

One node should log `LEADER` and the others `following leader`.

### 3. Check replication

In a fourth terminal, send a command to the leader's VM (this example assumes the leader is on svm-11):

```bash
curl -X POST http://svm-11.cs.helsinki.fi:52111/propose -d '{"command":"hello"}'
```

All three nodes should log `applied index ...: hello`. If the reply says `"accepted": false`, send the request to the node named in `leader`. `"accepted": true` only means the leader received it; the `applied` log shows that it was committed.

### Reset

Stop **all three** nodes first, then run on each VM:

```bash
rm -rf ~/svcdir/data
```

After changing the code, copy the files again and restart every node.

## AI usage

We used Claude (Anthropic). During topic selection, it helped with discussing ideas, writing the topic document and learning Raft. During implementation, it recommended the communication method and the implementation order, and it wrote the code for node communication, leader election and log replication, the test code and the VM configuration. It also explained the code and concepts, and guided VM deployment and troubleshooting. Ai was also used to update the test files to include authentification check.
