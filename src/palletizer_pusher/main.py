"""Entry point: run the pusher service and its integrated monitor together.

Both run in the same asyncio event loop and share a single ``Pusher``
instance, so the web monitor reads pusher state in-memory (no second ZeroMQ
subscriber).
"""

import asyncio
import signal
import sys

import uvicorn

from palletizer_pusher import config
from palletizer_pusher.monitor import build_app
from palletizer_pusher.pusher import Pusher


async def main() -> None:
    """Run the pusher and monitor web server concurrently."""
    pusher = Pusher(config.gpio, config.pusher)
    app = build_app(pusher)

    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host=config.monitor.host,
            port=config.monitor.port,
            log_level="info",
        )
    )

    loop = asyncio.get_event_loop()

    def signal_handler():
        pusher.log.log("SYSTEM", "Received shutdown signal")
        loop.create_task(pusher.cleanup_outputs())
        server.should_exit = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, signal_handler)

    pusher.log.log(
        "SYSTEM",
        f"Monitor web server starting on "
        f"http://{config.monitor.host}:{config.monitor.port}",
    )

    pusher_task = asyncio.create_task(pusher.start(), name="pusher")
    server_task = asyncio.create_task(server.serve(), name="monitor_server")

    # If either the pusher or the web server exits, tear the other down too.
    done, pending = await asyncio.wait(
        {pusher_task, server_task},
        return_when=asyncio.FIRST_COMPLETED,
    )

    server.should_exit = True
    for task in pending:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, SystemExit):
            pass

    # Surface any exception raised by the completed task(s).
    for task in done:
        exc = task.exception()
        if exc is not None:
            raise exc


def run() -> None:
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except (RuntimeError, Exception) as e:
        sys.exit(f"Fatal Pusher error: {e}")


if __name__ == "__main__":
    run()
