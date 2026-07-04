"""Internal ZeroMQ communication protocols and clients."""

import asyncio
import json
import time
from typing import Any, Awaitable, Callable

import pydantic
import zmq
import zmq.asyncio as zmqa

from palletizer_pusher import logger

_CTX: zmqa.Context | None = None


def get_context() -> zmqa.Context:
    global _CTX
    if _CTX:
        return _CTX
    _CTX = zmqa.Context.instance()
    return _CTX


class Message(pydantic.BaseModel):
    timestamp: float = pydantic.Field(default_factory=time.time)
    sender: str = ""
    receiver: str = ""
    protocol: str = ""
    category: str = ""
    payload: dict[str, Any] | None


# v0.1.0
class Error(pydantic.BaseModel):
    type: str
    message: str


class PubClient:
    """ZeroMQ Publish Client"""

    _context: zmqa.Context
    _socket: zmqa.Socket

    def __init__(
        self, ctx: zmqa.Context, host: str, port: int, linger: int = 0
    ) -> None:

        self._context = ctx
        self._socket = self._context.socket(zmq.PUB)
        self._host = host
        self._port = port
        self._socket.setsockopt(zmq.LINGER, linger)

    async def __aenter__(self) -> "PubClient":
        try:
            self._socket.bind(f"tcp://{self._host}:{self._port}")
            return self
        except zmq.ZMQError as e:
            logger.log("ERROR", f"ZMQ Client could not connect: {e}")
            raise e

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._socket is not None:
            self._socket.close()

    async def publish(self, msg: Message) -> None:
        await self._socket.send_json(msg.model_dump())


class SubClient:
    """ZeroMQ Subscribe Client"""

    _context: zmqa.Context
    _socket: zmqa.Socket
    _task: asyncio.Task
    _queue: asyncio.Queue

    def __init__(
        self, ctx: zmqa.Context, host: str, port: int, linger: int = 0
    ) -> None:

        self._context = ctx
        self._socket = self._context.socket(zmq.SUB)
        self._host = host
        self._port = port
        self._socket.setsockopt(zmq.SUBSCRIBE, b"")
        self._socket.setsockopt(zmq.LINGER, linger)
        self._queue = asyncio.Queue()

    async def __aenter__(self) -> "SubClient":
        try:
            self._socket.connect(f"tcp://{self._host}:{self._port}")
            self._task = asyncio.create_task(self._listen())
            return self
        except zmq.ZMQError as e:
            logger.log("ERROR", f"ZMQ Client could not connect: {e}")
            raise e

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._task.cancel()
        if self._socket is not None:
            self._socket.close()

    async def _listen(self) -> None:
        while True:
            try:
                raw = await self._socket.recv_json()
            except (zmq.ZMQError, json.JSONDecodeError):
                continue

            try:
                message = Message.model_validate(raw)
            except pydantic.ValidationError:
                continue

            await self._queue.put(message)

    async def get(self) -> Message:
        return await self._queue.get()


class RepServer:
    """ZeroMQ Rep Server"""

    _context: zmqa.Context
    _socket: zmqa.Socket
    _task: asyncio.Task

    def __init__(
        self,
        ctx: zmqa.Context,
        host: str,
        port: int,
        handler: Callable[[Message], Awaitable[Message]],
        linger: int = 0,
    ) -> None:

        self._context = ctx
        self._socket = self._context.socket(zmq.REP)
        self._host = host
        self._port = port
        self._socket.setsockopt(zmq.LINGER, linger)
        self._handler: Callable[[Message], Awaitable[Message]] = handler

        if not asyncio.iscoroutinefunction(handler):
            raise TypeError("Handler must be an async function")

    async def __aenter__(self) -> "RepServer":
        try:
            self._socket.bind(f"tcp://{self._host}:{self._port}")
            self._task = asyncio.create_task(self._serve())
            return self
        except zmq.ZMQError as e:
            logger.log("ERROR", f"ZMQ Server could not bind: {e}")
            raise e

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._task.cancel()
        if self._socket is not None:
            self._socket.close()

    async def _serve(self) -> None:
        while True:
            try:
                raw = await self._socket.recv_json()
            except asyncio.CancelledError:  # pylint: disable=try-except-raise
                raise
            except json.JSONDecodeError as e:
                err = Error(type="Invalid JSON", message=str(e))
                msg = Message(payload=err.model_dump())
                try:
                    await self._socket.send_json(msg.model_dump())
                except zmq.ZMQError:
                    pass
                continue
            except zmq.ZMQError:
                continue

            try:
                req = Message.model_validate(raw)
            except pydantic.ValidationError as e:
                err = Error(type="Validation Error", message=str(e.errors()))
                msg = Message(payload=err.model_dump())
                try:
                    await self._socket.send_json(msg.model_dump())
                except zmq.ZMQError:
                    continue
                continue

            rep: Message = await self._handler(req)
            try:
                await self._socket.send_json(rep.model_dump())
            except zmq.ZMQError:
                continue


class ReqClient:
    """ZeroMQ Req Client"""

    _context: zmqa.Context
    _socket: zmqa.Socket

    def __init__(
        self,
        ctx: zmqa.Context,
        host: str,
        port: int,
        timeout: float | None = None,
        linger: int = 0,
    ) -> None:

        self._context = ctx
        self._socket = self._context.socket(zmq.REQ)
        self._host = host
        self._port = port
        self._timeout = timeout
        self._socket.setsockopt(zmq.LINGER, linger)

    async def __aenter__(self) -> "ReqClient":
        try:
            self._socket.connect(f"tcp://{self._host}:{self._port}")
            return self
        except zmq.ZMQError as e:
            logger.log("ERROR", f"ZMQ Client could not connect: {e}")
            raise e

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._socket is not None:
            self._socket.close()

    async def request(self, msg: Message) -> Message:
        """Send a Message and wait for a Message reply."""

        await self._socket.send_json(msg.model_dump())

        try:
            if self._timeout is not None:
                raw = await asyncio.wait_for(
                    self._socket.recv_json(), timeout=self._timeout
                )
            else:
                raw = await self._socket.recv_json()
        except asyncio.TimeoutError:  # pylint: disable=try-except-raise
            raise
        except zmq.ZMQError:  # pylint: disable=try-except-raise
            raise

        return Message.model_validate(raw)
