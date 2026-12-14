# Replicated Service Directory (Raft)

A directory where services register their address under a name and clients look up the live ones. The registry is replicated with Raft, so 3 nodes survive the failure of 1.

## Status

| Item | Status |
|---|---|
| Node communication, leader election, log replication | Done, verified on 3 VMs (30 Nov) |
| register, lookup, heartbeat, TTL expiry | Done, tested locally, not yet on the VMs |
| Pre-Vote, snapshots, membership change, authentication | Done, tested locally, not yet on the VMs |
| Latency and throughput measurement | To do |
| Final report | In progress |

## Files

| File | Role |
|---|---|
| `raft.py` | Consensus: election, Pre-Vote, replication, snapshots, membership change |
| `transport.py` | Sending and receiving messages |
| `node.py` | Entry point of a registry node |
| `registry.py` | Service table, expiry, lookups |
| `auth.py`, `gen_secrets.py` | Request signing and key generation |
| `client.py` | Client library and command line tool |
| `service.py`, `agent.py` | Demo service that registers itself and sends heartbeats |
| `bench.py` | Latency and throughput measurement |
| `cluster.py` | Reads the node list |
| `config*.json` | Node addresses (`vm` = 3 VMs, `vm5` = 5 nodes on the VMs) |
| `test_*.py` | Local tests |

## Run locally

```bash
pip install -r requirements.txt
python node.py --id n1        # repeat with n2 and n3 in two more terminals
```

In another terminal:

```bash
python client.py register payment 127.0.0.1:9000
python client.py lookup payment
python client.py status
```

A registration expires after 15 seconds without a heartbeat. To keep one alive, run the demo service, which sends heartbeats by itself:

```bash
python service.py payment --host 127.0.0.1 --port 9000
python client.py call payment
```

Other client commands: `deregister`, `list`, `find`, `watch`, `members`, `add-node`, `remove-node`. Run `python client.py --help`.

## Authentication

Without `--secrets`, authentication is **off** and anyone who can reach the port can write. To switch it on:

```bash
python gen_secrets.py                                # writes secrets.json and prints the keys
python node.py --id n1 --secrets secrets.json        # every node uses the same file
export DS_KEY_ID=ops DS_KEY=<key printed for ops>    # in the terminal of the client
```

`ops` is the admin key; `add-node`, `remove-node` and fault injection need it. In Windows PowerShell use `$env:DS_KEY_ID="ops"; $env:DS_KEY="<key>"`. Do not commit `secrets.json`. Messages are signed but not encrypted.

## Tests

Stop any running local nodes first; the tests delete the local `data/` folder.

```bash
python test_election.py
python test_replication.py
python test_registry.py
python test_registry_unit.py
```

## Run on the VMs

Replace `USERNAME` with your university username.

### 1. Copy the files

From the project folder on your own computer:

```bash
ssh USERNAME@melkki.cs.helsinki.fi "mkdir -p svcdir"
scp *.py config.vm.json config.vm5.json requirements.txt USERNAME@melkki.cs.helsinki.fi:svcdir/
```

With authentication, copy `secrets.json` the same way. Then on melkki:

```bash
for h in svm-11 svm-11-2 svm-11-3; do
  ssh $h.cs.helsinki.fi 'mkdir -p ~/svcdir'
  scp ~/svcdir/* $h.cs.helsinki.fi:svcdir/
done
```

### 2. Start 3 nodes

Log in to melkki and then to one VM in each of three terminals.

```bash
cd ~/svcdir
python3 -m venv .venv              # first time only
source .venv/bin/activate          # every new terminal
pip install -r requirements.txt    # first time only
python node.py --id n1 --config config.vm.json
```

| VM | id |
|---|---|
| svm-11 | `n1` |
| svm-11-2 | `n2` |
| svm-11-3 | `n3` |

The id must match the VM. One node should log `LEADER` and the others `following leader`. Check from a fourth terminal:

```bash
python client.py --config config.vm.json status
```

### 3. Scale from 3 to 5 nodes without stopping

Start `n4` on svm-11 and `n5` on svm-11-2 as newcomers:

```bash
python node.py --id n4 --config config.vm5.json --join    # on svm-11
python node.py --id n5 --config config.vm5.json --join    # on svm-11-2
```

Then add them one at a time:

```bash
python client.py --config config.vm5.json add-node n4 http://svm-11.cs.helsinki.fi:52114
python client.py --config config.vm5.json add-node n5 http://svm-11-2.cs.helsinki.fi:52115
python client.py --config config.vm5.json status
```

With authentication, add `--secrets secrets.json` to every `node.py` command and set `DS_KEY_ID` / `DS_KEY` for the client.

### 4. Measure

```bash
python bench.py --config config.vm.json     # 3 nodes
python bench.py --config config.vm5.json    # after scaling to 5
```

### Reset

Stop **all** nodes first, then run on each VM:

```bash
rm -rf ~/svcdir/data
```

After changing the code, copy the files again and restart every node.
