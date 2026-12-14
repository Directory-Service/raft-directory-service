import argparse
import asyncio
import json
import logging

from raft import Raft
from transport import Transport
import sys
import auth
from cluster import load_cluster, urls
from registry import Registry



def describe(command):
    if isinstance(command, dict) and "op" in command:
        parts = [command["op"], command.get("name", ""), command.get("addr", "")]
        return " ".join(p for p in parts if p)
    return command if isinstance(command, str) else json.dumps(command)


async def amain(args):
    nodes = load_cluster(args.config)
    if args.id not in nodes:
        sys.exit(f"{args.id} is not in {args.config} (known: {', '.join(sorted(nodes))})")
    me = nodes[args.id]
    all_urls = urls(nodes)

    members = {} if args.join else dict(all_urls)
    peers = sorted(n for n in members if n != args.id)

    log = logging.getLogger(args.id)
    policy = signer = None
    if args.secrets:
        data = auth.load_secrets(args.secrets)
        policy = auth.Policy(data)
        signer = lambda path, body: auth.sign("cluster", data["cluster_key"], path, body)
    else:
        logging.getLogger(args.id).warning("AUTHENTICATION IS OFF: anyone who can reach this port can write")

    transport = Transport(args.id, all_urls, signer=signer, policy=policy)
    registry = Registry(args.id, all_urls)

    def apply(index, command):
        log.info("applied index %d: %s", index, describe(command))
        registry.apply(index, command)

    raft = Raft(
        args.id, members, transport.send, apply,
        data_dir=args.data_dir,
        on_role=registry.on_role,
        snapshot=registry.snapshot,
        restore=registry.restore,
        addr_book=transport.peers
    )
    registry.attach(raft)

    async def propose(message):
        index = raft.propose(message.get("command"))
        if index is None:
            return {"accepted": False, "leader": raft.leader_id}
        return {"accepted": True, "index": index}

    def guarded(handler):
        async def run(message):
            try:
                return await handler(message)
            except Exception:
                log.exception("handler failed")
                return {"ok": False, "error": "internal"}
        return run

    handlers = {
        "request_vote": raft.on_request_vote,
        "pre_vote": raft.on_pre_vote,
        "install_snapshot": raft.on_install_snapshot,
        "append_entries": raft.on_append_entries,
        "register": guarded(registry.handle_register),
        "deregister": guarded(registry.handle_deregister),
        "heartbeat": guarded(registry.handle_heartbeat),
        "lookup": guarded(registry.handle_lookup),
        "list": guarded(registry.handle_list),
        "find": guarded(registry.handle_find),
        "members": guarded(registry.handle_members),
        "add_server": guarded(registry.handle_add_server),
        "remove_server": guarded(registry.handle_remove_server),
        "status": guarded(registry.handle_status),
        "dump": guarded(registry.handle_dump),
    }

    if args.faults:
        handlers["propose"] = propose

        async def fault(message):
            transport.isolated = bool(message.get("isolate"))
            log.warning("FAULT INJECTION: peer traffic %s",
                        "DROPPED" if transport.isolated else "restored")
            return {"ok": True, "isolated": transport.isolated}
        handlers["fault"] = fault

    await transport.start(me.get("bind", me["host"]), me["port"], handlers)
    registry.start()
    log.info("node %s listening on %s:%d, peers %s", args.id,
            me.get("bind", me["host"]), me["port"], peers or "none")
    try:
        await raft.run()
    finally:
        await registry.close()
        await transport.close()



def main():
    parser = argparse.ArgumentParser(description="replicated service directory node")
    parser.add_argument("--id", required=True)
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--secrets", help="secrets.json (see gen_secrets.py); switches authentication on")
    parser.add_argument("--join", action="store_true",
                        help="start as a non-voting newcomer; a leader must add this node")
    parser.add_argument("--faults", action="store_true",
                        help="enable /fault and raw /propose (demo and tests only, no authentication)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(name)s %(message)s")
    try:
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
