import logging
import threading
from client import RegistryError


class ServiceAgent:
    def __init__(self, client, name, addr, ttl=15.0, interval=5.0, meta=None, log=None):
        if interval * 2 > ttl:
            raise ValueError("heartbeat interval must be well below the TTL, or one lost packet kills us")
        self.client, self.name, self.addr = client, name, addr
        self.ttl, self.interval, self.meta = ttl, interval, meta or {}
        self.log = log or logging.getLogger(f"agent.{name}")
        self.registered = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def _run(self):
        while not self._stop.is_set():
            try:
                if not self.registered:
                    reply = self.client.register(self.name, self.addr, ttl=self.ttl, meta=self.meta)
                    self.registered = bool(reply.get("ok"))
                    if self.registered:
                        self.log.info("registered %s (rid %s, ttl %gs) via %s", self.addr,
                                      reply["rid"], reply["ttl"], reply["leader"])
                    else:
                        self.log.warning("register refused: %s", reply.get("error"))
                else:
                    reply = self.client.heartbeat(self.name, self.addr)
                    if not reply.get("ok"):
                        self.log.warning("heartbeat answered %s, registering again", reply.get("error"))
                        self.registered = False
                        continue
            except RegistryError as e:
                self.log.warning("directory unreachable (%s); still serving, will keep trying", e)
            self._stop.wait(self.interval)

    def stop(self, deregister=True):
        self._stop.set()
        self._thread.join(timeout=self.interval + 2)
        if not deregister:
            return
        try:
            self.client.deregister(self.name, self.addr, deadline=3)
            self.log.info("deregistered")
        except RegistryError:
            self.log.info("could not deregister (directory unreachable); the TTL will clean up")
