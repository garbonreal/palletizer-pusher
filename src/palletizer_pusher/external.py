"""External MQTT communication protocols and clients."""

import asyncio
import json
from typing import Awaitable, Callable, Optional

import aiomqtt

from palletizer_pusher import logger


class MQTTClient(aiomqtt.Client):
    """MQTT Client"""

    _listener: asyncio.Task
    _tasks: list[asyncio.Task]
    _handler: Callable[[dict], Awaitable[dict]]

    def __init__(
        self,
        host: str,
        port: int,
        identifier: str,
        keepalive: int,
        handler: Callable[[dict], Awaitable[dict]],
        lwt_payload: Optional[str] = None,
        lwt_topic: Optional[str] = None,
    ):
        self._handler = handler
        self._tasks = []
        if lwt_payload and lwt_topic:
            will = aiomqtt.Will(topic=lwt_topic, payload=lwt_payload)
        else:
            will = None
        super().__init__(
            hostname=host,
            port=port,
            identifier=identifier,
            protocol=aiomqtt.ProtocolVersion.V5,
            keepalive=keepalive,
            will=will,
        )

    async def __aenter__(self):
        result = await super().__aenter__()
        self._listener = asyncio.create_task(self._listen())
        logger.log("MQTT", "MQTTClient connected + listener started")
        return result

    async def __aexit__(self, exc_type, exc, tb):
        self._listener.cancel()
        try:
            await self._listener
        except asyncio.CancelledError:
            pass
        logger.log("MQTT", "MQTTClient closed + listener stopped")
        return await super().__aexit__(exc_type, exc, tb)

    async def subscribe(self, *args, **kwargs) -> None:
        result = await super().subscribe(*args, **kwargs)
        topic = args[0] if args else kwargs["topic"]
        logger.log("MQTT", f"Subscribed to {topic}")
        return result

    async def _listen(self) -> None:
        try:
            async for message in self.messages:
                try:
                    parsed = {
                        "topic": str(message.topic),
                        "data": json.loads(message.payload.decode()),
                    }

                    task = asyncio.create_task(self._handler(parsed))
                    task.add_done_callback(self._tasks.remove)
                    self._tasks.append(task)
                except json.JSONDecodeError:
                    logger.log(
                        "WARNING", "MQTT JSON Decode Error, message ignored"
                    )
                    continue
        except asyncio.CancelledError:
            for task in self._tasks:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            raise
