import argparse
import json
import logging
import os
import signal
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from client import RegistryClient, RegistryError


def make_handler(name, addr):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"service": name, "addr": addr, "pid": os.getpid()}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser(description="demo service instance")
    parser.add_argument("name")
    parser.add_argument("--host", default=socket.gethostname(),
                        help="address other machines should use to reach this instance")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--ttl", type=float, default=15.0)
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between heartbeats")
    args = parser.parse_args()
    if args.interval * 2 > args.ttl:
        parser.error("heartbeat interval must be well below the TTL, or one lost packet kills us")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    log = logging.getLogger(f"{args.name}@{args.port}")
    addr = f"{args.host}:{args.port}"

    server = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(args.name, addr))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    client = RegistryClient.from_config(args.config, deadline=args.interval)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    registered = False
    while not stop.is_set():
        try:
            if not registered:
                reply = client.register(args.name, addr, ttl=args.ttl,
                                        meta={"pid": os.getpid()})
                registered = bool(reply.get("ok"))
                if registered:
                    log.info("registered %s (rid %s, ttl %gs) via %s", addr, reply["rid"],
                             reply["ttl"], reply["leader"])
                else:
                    log.warning("register refused: %s", reply.get("error"))
            else:
                reply = client.heartbeat(args.name, addr)
                if not reply.get("ok"):
                    log.warning("heartbeat answered %s, registering again", reply.get("error"))
                    registered = False
                    continue
        except RegistryError as e:
            log.warning("directory unreachable (%s); still serving, will keep trying", e)
        stop.wait(args.interval)

    try:
        client.deregister(args.name, addr, deadline=3)
        log.info("deregistered")
    except RegistryError:
        log.info("could not deregister (directory unreachable); the TTL will clean up")
    server.shutdown()


if __name__ == "__main__":
    main()
