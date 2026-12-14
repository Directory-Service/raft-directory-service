import asyncio
import logging

import aiohttp
from aiohttp import web

from auth import PEER


class Transport:
    def __init__(self, node_id, peers, timeout=0.5, signer=None, policy=None):
        self.node_id = node_id
        self.peers = peers
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.session = None
        self.runner = None
        self.isolated = False
        self.signer = signer
        self.policy = policy

    async def start(self, host, port, handlers):
        app = web.Application(client_max_size=2 * 1024 * 1024)
        for name, handler in handlers.items():
            app.router.add_post(f"/{name}", self._wrap(name, handler))
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        await web.TCPSite(self.runner, host, port).start()
        self.session = aiohttp.ClientSession(timeout=self.timeout)

    def _wrap(self, name, handler):
        async def endpoint(request):
            message = await request.json()
            if self.policy is not None:
                ctx, why = self.policy.check(name, message)
                if why:
                    logging.getLogger(self.node_id).warning("rejected /%s: %s", name, why)
                    if name in PEER:
                        raise web.HTTPUnauthorized()
                    return web.json_response({"ok": False, "error": "unauthorized", "detail": why})
            else:
                ctx = {"kid": "anonymous", "admin": True}
            message.pop("_auth", None)
            message["_ctx"] = ctx
            target = message.get("to")
            if self.isolated and target is not None:
                raise web.HTTPConflict()
            if target is not None and target != self.node_id:
                logging.getLogger(self.node_id).warning(
                    "wrong target: message was for %s", target)
                raise web.HTTPConflict()
            reply = await handler(message)
            return web.json_response(reply)
        return endpoint

    async def send(self, peer_id, name, message):
        if self.isolated:
            return None
        url = f"{self.peers[peer_id]}/{name}"
        try:
            body = {**message, "to": peer_id}
            if self.signer is not None:
                body = self.signer(name, body)
            async with self.session.post(url, json=body) as response:
                response.raise_for_status()
                return await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None

    async def close(self):
        await self.session.close()
        await self.runner.cleanup()