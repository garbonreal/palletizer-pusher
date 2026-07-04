"""Integrated monitor web server.

Serves a real-time frontend that visualises the pusher's live state.  Unlike
the old standalone ``pusher_monitor_server.py`` it does not open a second
ZeroMQ subscriber - it reads the running :class:`~palletizer_pusher.pusher.
Pusher` instance's in-memory state directly, removing the redundant fan-out.
"""

import asyncio
import json
import pathlib

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from palletizer_pusher import config, logger
from palletizer_pusher.pusher import Pusher

BASE_DIR = pathlib.Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
INDEX_HTML = STATIC_DIR / "index.html"


def build_app(pusher: Pusher) -> FastAPI:
    """Build the FastAPI monitor app bound to a live ``Pusher`` instance."""

    app = FastAPI(title="Palletizer Pusher Monitor")

    @app.get("/")
    async def get_root() -> HTMLResponse:
        """Serve the frontend HTML."""
        return HTMLResponse(content=INDEX_HTML.read_text(encoding="utf-8"))

    @app.get("/api/config")
    async def get_config() -> dict:
        """Get server configuration for the frontend header."""
        return {
            "pusher_id": config.monitor.pusher_id,
            "rfid_ip": config.monitor.rfid_ip,
            "rfid_port": config.monitor.rfid_port,
        }

    @app.get("/api/state")
    async def get_state() -> dict:
        """Get current pusher state via HTTP."""
        return pusher.get_monitor_state()

    @app.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        """WebSocket endpoint for real-time updates."""
        await websocket.accept()
        logger.log("SYSTEM", f"Monitor WS client connected {websocket.client}")

        last_state = None
        interval = config.monitor.websocket_update_interval_s
        try:
            while True:
                state = pusher.get_monitor_state()

                # Only push when something changed (ignoring the timestamp).
                comparable = dict(state)
                comparable.pop("timestamp", None)
                state_str = json.dumps(comparable, sort_keys=True)
                if state_str != last_state:
                    last_state = state_str
                    await websocket.send_json(state)

                await asyncio.sleep(interval)
        except asyncio.CancelledError:
            logger.log("SYSTEM", f"Monitor WS client cancelled {websocket.client}")
        except WebSocketDisconnect:
            logger.log(
                "SYSTEM", f"Monitor WS client disconnected {websocket.client}"
            )
        except Exception as e:
            logger.log("ERROR", f"Monitor WS error: {type(e).__name__}: {e}")
            try:
                await websocket.close()
            except Exception:
                pass

    return app
