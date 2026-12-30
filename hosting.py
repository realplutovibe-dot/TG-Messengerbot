import logging
import os
from aiohttp import web

logger = logging.getLogger(__name__)


async def health_check(request: web.Request) -> web.Response:
    return web.Response(text="OK - bot health check passed", status=200)


async def start_hosting_server(port: int | None = None) -> web.AppRunner:
    listen_port = port or int(os.getenv("PORT", "10000"))
    app = web.Application()
    app.router.add_get("/", health_check)
    app.router.add_get("/health", health_check)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", listen_port)
    await site.start()
    logger.info("Hosting health server listening on 0.0.0.0:%s", listen_port)
    return runner
