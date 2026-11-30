import argparse
import asyncio
import json
import logging

from raft import Raft
from transport import Transport


async def run(node_id, config):
    me = config["nodes"][node_id]
    peers = {
        peer_id: f"http://{addr['host']}:{addr['port']}"
        for peer_id, addr in config["nodes"].items()
        if peer_id != node_id
    }
    transport = Transport(node_id, peers)
    log = logging.getLogger(node_id)

    def apply(index, command):
        log.info("applied index %d: %s", index, command)

    raft = Raft(node_id, list(peers), transport.send, apply)

    async def on_propose(message):
        index = raft.propose(message["command"])
        return {"accepted": index is not None, "index": index,
                "leader": raft.leader_id}

    await transport.start(
        me.get("bind", me["host"]),
        me["port"],
        {"request_vote": raft.on_request_vote,
         "append_entries": raft.on_append_entries,
         "propose": on_propose},
    )
    try:
        await raft.run()
    finally:
        await transport.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--config", default="config.json")
    args = parser.parse_args()
    with open(args.config) as f:
        config = json.load(f)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s.%(msecs)03d [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    try:
        asyncio.run(run(args.id, config))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
