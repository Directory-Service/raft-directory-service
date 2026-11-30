import asyncio
import logging

import aiohttp
from aiohttp import web


class Transport:
    def __init__(self, node_id, peers, timeout=0.5):
        self.node_id = node_id
        self.peers = peers  # {"n2": "http://127.0.0.1:5002", ...}
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.session = None
        self.runner = None

    async def start(self, host, port, handlers):
        app = web.Application()
        for name, handler in handlers.items():
            app.router.add_post(f"/{name}", self._wrap(handler))
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        await web.TCPSite(self.runner, host, port).start()
        self.session = aiohttp.ClientSession(timeout=self.timeout)

    def _wrap(self, handler):
        async def endpoint(request):
            message = await request.json()
            target = message.get("to")
            if target is not None and target != self.node_id:
                logging.getLogger(self.node_id).warning(
                    "wrong target: message was for %s", target)
                raise web.HTTPConflict()
            reply = await handler(message)
            return web.json_response(reply)
        return endpoint

    async def send(self, peer_id, name, message):
        url = f"{self.peers[peer_id]}/{name}"
        try:
            async with self.session.post(url, json={**message, "to": peer_id}) as response:
                response.raise_for_status()
                return await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None

    async def close(self):
        await self.session.close()
        await self.runner.cleanup()
