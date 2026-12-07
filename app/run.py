"""Arka plan süreçleri: python -m app.run relay | worker"""

import asyncio
import logging
import signal
import socket
import sys

from .config import settings
from .relay import relay_once
from .resources import open_db, open_redis
from .worker import Worker


async def main(role: str) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)

    pool, redis = await open_db(settings), await open_redis(settings)
    worker = Worker(pool, redis, settings, name=socket.gethostname())
    while not stop.is_set():
        try:
            if role == "worker":
                await worker.run_once()
            elif not await relay_once(pool, redis, settings):
                await asyncio.sleep(0.1)
        except Exception:
            logging.exception("%s bağlantı hatası, yeniden denenecek", role)
            await asyncio.sleep(1)
    await redis.aclose()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
