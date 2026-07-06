"""Pusher Service for Palletizer System

This service coordinates box handling logic based on GPIO state updates.
It consumes GPIO state messages, drives GPIO outputs via commands,
and publishes high-level pusher state to the main controller.

Architecture:
- Async event-loop driven
- ZeroMQ:
    - SUB: receive GPIO state snapshots
    - REQ: control GPIO outputs
    - PUB: publish pusher state
    - REP: accept control commands from main controller
- Task-based state machine with timeout protection
- Fail-fast on hardware, timeout, or safety errors

The pusher also exposes its live state in-memory via ``get_monitor_state`` so
the integrated web monitor can render it without a second ZeroMQ subscriber.
"""

import asyncio
import sys
import traceback
from collections import deque
from datetime import datetime
from typing import Callable, Coroutine, Optional

import pymongo

from palletizer_pusher import config, mongodb, logger
from palletizer_pusher.models import GpioConfig, PusherConfig, PusherStatus
from palletizer_pusher.external import MQTTClient
from palletizer_pusher import internal
from palletizer_pusher.internal import (
    Message,
    PubClient,
    RepServer,
    ReqClient,
    SubClient,
)
from palletizer_pusher.db import (
    refresh_eligible_tag_cache,
    append_palletizer_event,
)


GPIO_KEYS = [
    "box_pusher",
    "box_blocker",
    "box_stopper",
    "box_read_sensor",
    "box_push_sensor",
    "box_stop_sensor",
    "box_fix_sensor",
    "estop",
    "high_limit",
    "low_limit",
]


class Pusher:
    """Pusher service for managing all box pushing operations.

    Responsibilities:
        - React to GPIO state transitions (edge-triggered)
        - Execute pusher actions with timeout guarantees
        - Maintain a strict single-task execution model
        - Publish pusher state and error reasons
        - Shutdown safely on error, timeout, or E-stop
    """

    def __init__(
        self,
        gpio_config: GpioConfig,
        pusher_config: PusherConfig,
        log = logger
    ):
        """Initialize Pusher service.

        Args:
            - gpio_config: GPIO configuration
            - pusher_config: Pusher configuration
            - log: Custom logger instance

        Sets up:
            - ZMQ sockets (GPIO + main controller)
            - MQTT subscriptions for recipe / RFID data
            - Internal state machine and task guards
            - GPIO state cache for edge detection
        """
        self._gpio_config = gpio_config
        self._pusher_config = pusher_config
        self._shutdown_event = asyncio.Event()
        self._restart_event = asyncio.Event()
        self._process_error_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._error_reason: Optional[str] = None
        self._curr_tag: Optional[tuple[str, datetime]] = None  # (tag_id, ts)
        self._pusher_state = PusherStatus.OFFLINE
        self._target_product_id: Optional[str] = "UNKNOWN"
        self._pallet_ready: bool = False
        self._gpio_state_cache: dict[str, bool] = {}
        self._pusher_task = None
        
        # Push-retraction state tracking
        self._push_start_time: Optional[datetime] = None
        self._retraction_task = None
        self._retraction_attempt: int = 0

        self._long_belt_speed_hz = pusher_config.long_belt_speed_hz
        self._short_belt_speed_hz = pusher_config.short_belt_speed_hz

        # Cached tags
        self._eligible_tag_ids: set[str] = set()

        # Tag history for frontend monitoring
        self._tag_history: deque = deque(maxlen=50)  # Keep last 50 tags
        self._channel_tags: list[tuple[str, datetime]] = []
        self._channel_eligible_tags: list[tuple[str, datetime]] = []

        # MQTT client
        self._mqtt: MQTTClient = None

        # MongoDB box repository
        self._box_repo = None

        # ZeroMQ clients
        self._zmq_ctx = internal.get_context()
        self._zmq_main_pub: Optional[PubClient] = None
        self._zmq_main_rep: Optional[RepServer] = None
        self._zmq_gpio_sub: Optional[SubClient] = None
        self._zmq_gpio_req: Optional[ReqClient] = None

        self.log = log

        self.log.log(
            "SYSTEM",
            "Pusher ZMQ initialized | "
            f"Main REP={pusher_config.zmq_main_rep_host}:"
            f"{pusher_config.zmq_main_rep_port}, "
            f"Main PUB={pusher_config.zmq_main_pub_host}:"
            f"{pusher_config.zmq_main_pub_port} | "
            f"GPIO REQ-> {gpio_config.zmq_gpio_rep_host}:"
            f"{gpio_config.zmq_gpio_rep_port}, "
            f"GPIO SUB<- {gpio_config.zmq_gpio_pub_host}:"
            f"{gpio_config.zmq_gpio_pub_port}"
        )

    async def start(self) -> None:
        """Start Pusher handler and all subsystems."""
        self.log.log("SYSTEM", "Pusher starting...")

        try:
            # Initialize Pusher controller with event callback
            self._pusher_state = PusherStatus.IDLE

            # Setup pusher -> main ZeroMQ publisher
            self._zmq_main_pub = PubClient(
                ctx=self._zmq_ctx,
                host=self._pusher_config.zmq_main_pub_host,
                port=self._pusher_config.zmq_main_pub_port,
                linger=1000,
            )

            # Setup main -> pusher ZeroMQ responder
            self._zmq_main_rep = RepServer(
                ctx=self._zmq_ctx,
                host=self._pusher_config.zmq_main_rep_host,
                port=self._pusher_config.zmq_main_rep_port,
                handler=self._handle_command,
                linger=1000,
            )

            # Setup pusher -> GPIO  ZeroMQ requester
            self._zmq_gpio_req = ReqClient(
                ctx=self._zmq_ctx,
                host=self._gpio_config.zmq_gpio_rep_host,
                port=self._gpio_config.zmq_gpio_rep_port,
                timeout=1.0,
                linger=1000,
            )

            # Setup GPIO -> pusher ZeroMQ subscriber
            self._zmq_gpio_sub = SubClient(
                ctx=self._zmq_ctx,
                host=self._gpio_config.zmq_gpio_pub_host,
                port=self._gpio_config.zmq_gpio_pub_port,
                linger=1000,
            )

            self._mqtt = MQTTClient(
                host=self._pusher_config.mqtt_host,
                port=self._pusher_config.mqtt_port,
                identifier=self._pusher_config.mqtt_client,
                keepalive=self._pusher_config.keepalive,
                handler=self._handle_mqtt
            )

            async with (
                self._zmq_main_rep,
                self._zmq_main_pub,
                self._zmq_gpio_sub,
                self._zmq_gpio_req,
                self._mqtt
            ):
                await self._mqtt.subscribe(self._pusher_config.rfid_topic)

                # Start background tasks
                events_task = asyncio.create_task(
                    self._events_handler(),
                    name="events_handler",
                )
                pub_task = asyncio.create_task(
                    self._pusher_state_publisher(),
                    name="pusher_state_publisher",
                )
                history_task = asyncio.create_task(
                    self.eligible_tag_cache_refresher(),
                    name="eligible_tag_cache_refresher",
                )

                self._tasks = [events_task, pub_task, history_task]

                self.log.log("SYSTEM", "Pusher started successfully")

                # Wait until either:
                # 1. signal received from OS to shutdown
                # 2. restart cmd from main controller
                _, _ = await asyncio.wait(
                    {
                        asyncio.create_task(self._shutdown_event.wait()),
                        asyncio.create_task(self._restart_event.wait()),
                    },
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if self._shutdown_event.is_set():
                    self.log.log("SYSTEM", "Shutdown event received.")
                    await self._shutdown()
                elif self._restart_event.is_set():
                    self.log.log("SYSTEM", "Restart event received.")
                    await self._cancel_pusher_task()
                    await self.cleanup_outputs()
                    await self._shutdown()
                    sys.exit("Pusher restarting by command.")

        except Exception:
            self._error(
                f"Pusher running unexpected error: {traceback.format_exc()}"
            )
            await self._shutdown()
            raise

    async def _shutdown(self) -> None:
        """Gracefully shutdown Pusher handler."""
        self.log.log("SYSTEM", "Pusher shutting down...")

        # Cancel all background tasks
        for task in self._tasks:
            task.cancel()

        # Wait for tasks to complete
        await asyncio.gather(*self._tasks, return_exceptions=True)

        self.log.log("SYSTEM", "Pusher shutdown complete")

    async def cleanup_outputs(self) -> None:
        """Cleanup resources if needed."""
        # Cancel retraction task if active
        if self._retraction_task and not self._retraction_task.done():
            self._retraction_task.cancel()
            try:
                await self._retraction_task
            except asyncio.CancelledError:
                pass
            finally:
                self._retraction_task = None
                self._push_start_time = None
        
        for name in ("box_pusher", "box_blocker", "box_stopper"):
            try:
                await self._set_gpio_output(name, False)
            except Exception as e:
                self.log.log(
                    "ERROR",
                    f"Failed to reset {name} during shutdown: {e}"
                )
        self._shutdown_event.set()

    def _error(self, reason: str) -> bool:
        """Set error state and log the reason."""
        self._pusher_state = PusherStatus.ERROR
        if self._error_reason is None:
            self._error_reason = reason
        else:
            self._error_reason += f"; {reason}"
        self.log.log("ERROR", reason)
        return False

    async def _set_gpio_output(
        self,
        name: str,
        value: bool,
    ) -> bool:
        """
        Set a GPIO output via GPIO service and verify the result.
        """
        payload = {
            "cmd_payload": {
                "action": {
                    name: value
                }
            }
        }

        msg = Message(
            sender="pusher",
            receiver="gpio",
            protocol="request",
            category="gpio_control",
            payload=payload,
        )

        try:
            reply = await self._zmq_gpio_req.request(msg)
        except Exception as e:
            raise e

        if not reply or not isinstance(reply.payload, dict):
            raise RuntimeError("Invalid GPIO reply")

        actual = reply.payload.get(name)

        if actual is value:
            self.log.log("SYSTEM", f"GPIO {name} set {value} successfully")
            return True

        raise RuntimeError(f"GPIO {name} set failed")

    def _start_task(
        self, coro_factory: Callable[[], Coroutine]
    ) -> None:
        if self._pusher_task and not self._pusher_task.done():
            raise RuntimeError("Pusher task already in progress")
        coro = coro_factory()

        self._pusher_task = asyncio.create_task(coro)
        self._pusher_task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task) -> None:
        try:
            task.result()
        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Pusher task cancelled")
            self._shutdown_event.set()
        except Exception:
            self._process_error_event.set()
        finally:
            self._pusher_task = None

    def _on_retraction_task_done(self, task: asyncio.Task) -> None:
        try:
            task.result()
        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Retraction task cancelled")
            self._push_start_time = None
            self._retraction_task = None
        except Exception as e:
            self.log.log("ERROR", f"Retraction task failed: {e}")
            self._process_error_event.set()
            self._push_start_time = None
            self._retraction_task = None

    async def eligible_tag_cache_refresher(self) -> None:
        self.log.log("SYSTEM", "Eligible RFID cache refresher started")
        try:
            while not self._shutdown_event.is_set():
                try:
                    if mongodb.product_history is None:
                        self.log.log(
                            "WARNING",
                            "Database disconnection."
                        )
                        continue

                    if not self._target_product_id:
                        self.log.log(
                            "WARNING",
                            "No target product id loaded."
                        )
                        await asyncio.sleep(1)
                        continue

                    self._eligible_tag_ids = (
                        await refresh_eligible_tag_cache(
                            self._target_product_id
                        )
                    )
                    self.log.log(
                        "SYSTEM",
                        f"Eligible RFID cache refreshed: "
                        f"{len(self._eligible_tag_ids)} tags"
                    )
                except (
                    pymongo.errors.PyMongoError,
                    asyncio.TimeoutError,
                ) as e:
                    self.log.log(
                        "ERROR",
                        f"Failed to refresh eligible RFID cache: {e}",
                    )
                except Exception as e:
                    self.log.log(
                        "ERROR",
                        f"Unexpected eligible RFID cache error: {e}",
                    )

                try:
                    await asyncio.wait_for(
                        self._shutdown_event.wait(),
                        timeout=self._pusher_config.history_poll_interval_s,
                    )
                except asyncio.TimeoutError:
                    continue

        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Eligible RFID cache refresher stopped")
            raise

    async def _handle_box_push(self, gpio: dict):
        if (
            gpio["box_blocker"]
            and not gpio["box_pusher"]
            and not gpio["box_stop_sensor"]
            and not gpio["box_stopper"]
        ):
            # Step 1: Push box by box_pusher True
            try:
                await self._set_gpio_output("box_pusher", True)
            except Exception as e:
                self._error(f"Failed to set box_pusher: {e}")
                raise RuntimeError(
                    f"Failed to set box_pusher: {e}"
                ) from e

            # Should be very short
            await asyncio.sleep(self._pusher_config.push_duration_s)

            # Step 2: Drag box by box_blocker False
            try:
                await self._set_gpio_output("box_blocker", False)
            except Exception as e:
                self._error(f"Failed to reset box_blocker: {e}")
                raise RuntimeError(
                    f"Failed to reset box_blocker: {e}"
                ) from e

            # Step 3: Start to find chance to retract box_pusher
            self._pusher_state = PusherStatus.PUSHED
            self.log.log("SYSTEM", "Box pushed successfully")

            self._push_start_time = datetime.now()
            self._retraction_attempt = 0
            self._retraction_task = asyncio.create_task(
                self._handle_push_retraction()
            )
            self._retraction_task.add_done_callback(self._on_retraction_task_done)
            
            return
        else:
            self._error("Box push sensor in unexpected state")
            raise RuntimeError("Box push sensor in unexpected state")

    async def _handle_box_fix(self, gpio: dict):
        if not gpio["box_stopper"]:
            try:
                await self._set_gpio_output("box_stopper", True)
            except Exception as e:
                self._error(f"Failed to set box_stopper: {e}")
                raise RuntimeError(
                    f"Failed to set box_stopper: {e}"
                ) from e

            # short delay to ensure gpio state stabilizes
            await asyncio.sleep(self._pusher_config.stop_duration_s)

            self.log.log("SYSTEM", "Box fixed successfully")
            self._pusher_state = PusherStatus.STOPPED

            if self._curr_tag:
                try:
                    await append_palletizer_event(self._curr_tag[0])
                    self.log.log(
                        "SYSTEM",
                        f"Appended palletizer event for tag_id={self._curr_tag[0]}"
                    )
                except Exception as e:
                    self.log.log(
                        "ERROR",
                        f"Failed to append palletizer event for tag_id="
                        f"{self._curr_tag[0]}: {e}"
                    )

                try:
                    if self._curr_tag[0] in self._eligible_tag_ids:
                        self._eligible_tag_ids.remove(self._curr_tag[0])
                        self.log.log(
                            "SYSTEM",
                            f"{self._curr_tag[0]} pushed, removed from "
                            f"eigible set"
                        )
                except Exception as e:
                    self.log.log(
                        "ERROR",
                        f"Failed to remove for tag_id="
                        f"{self._curr_tag[0]} from eigible set: {e}"
                    )

            self._curr_tag = None

            return
        else:
            self._error("Box stop sensor in unexpected state")
            raise RuntimeError("Box stop sensor in unexpected state")

    async def _handle_box_refix(self):
        try:
            await self._set_gpio_output("box_stopper", True)

        except Exception as e:
            self._error(f"Failed to set box_stopper: {e}")
            raise RuntimeError(
                f"Failed to set box_stopper: {e}"
            ) from e

        # short delay to ensure gpio state stabilizes
        await asyncio.sleep(self._pusher_config.stop_duration_s)

        self.log.log("SYSTEM", "Box refixed successfully")
        self._pusher_state = PusherStatus.STOPPED
        return

    async def _handle_push_retraction(self):
        """Automatically retract pusher after push.
        
        Logic:
        1. Wait for box_stop_sensor to trigger or 5s timeout
        2. Attempt to retract (check that box_read_sensor and box_push_sensor are off)
        3. If conditions not met, wait 1s and retry (max 5 attempts)
        4. If all retries fail, enter ERROR state
        5. Also monitor for PUSHED timeout (6s) - if timeout occurs, enter ERROR
        """
        try:
            # Record when push started for timeout tracking
            if self._push_start_time is None:
                self._push_start_time = datetime.now()
            
            # Wait for box_stop_sensor to trigger or 5s timeout
            timeout_seconds = 5
            elapsed = 0
            check_interval = 0.1
            
            self.log.log(
                "SYSTEM",
                "Push retraction task started, waiting for box_stop_sensor or 5s timeout"
            )
            
            while elapsed < timeout_seconds:
                # Check if we've exceeded the 6s PUSHED timeout
                push_elapsed = (datetime.now() - self._push_start_time).total_seconds()
                if push_elapsed > 5:
                    self._error(
                        "Box entered PUSHED state for more " \
                        f"than {timeout_seconds} seconds without reaching STOPPED"
                    )
                    raise RuntimeError(f"PUSHED state timeout ({timeout_seconds}s)")
                
                # Check if box_stop_sensor is triggered
                if self._gpio_state_cache.get("box_stop_sensor"):
                    self.log.log(
                        "SYSTEM",
                        "box_stop_sensor triggered, starting retraction"
                    )
                    break
                
                await asyncio.sleep(check_interval)
                elapsed += check_interval
            
            self.log.log("SYSTEM", "Attempting to retract pusher...")
            
            # Now attempt retraction with retry logic
            max_retries = 5
            retry_count = 0
            push_elapsed = (datetime.now() - self._push_start_time).total_seconds()
            
            while retry_count < max_retries:
                # Check timeout again before each retry
                push_elapsed = (datetime.now() - self._push_start_time).total_seconds()
                if push_elapsed > timeout_seconds * 2:
                    self._error(
                        f"Box entered PUSHED state for more than {2*timeout_seconds}" \
                        f" seconds without reaching STOPPED (retry attempt {retry_count + 1})"
                    )
                    raise RuntimeError("PUSHED state timeout during retraction attempts")
                
                # Check if both sensors are off
                if (
                    not self._gpio_state_cache.get("box_read_sensor")
                    and not self._gpio_state_cache.get("box_push_sensor")
                ):
                    self.log.log("SYSTEM", "Sensors clear, proceeding with retraction")
                    try:
                        await self._set_gpio_output("box_pusher", False)
                        self.log.log("SYSTEM", "box_pusher set to False successfully")
                    except Exception as e:
                        self._error(f"Failed to retract box_pusher: {e}")
                        raise RuntimeError(f"Failed to retract box_pusher: {e}") from e
                    return
                else:
                    # Sensors not clear yet
                    retry_count += 1
                    if retry_count < max_retries:
                        self.log.log(
                            "WARNING",
                            f"Sensors not clear yet (box_read_sensor={self._gpio_state_cache.get('box_read_sensor')}, "
                            f"box_push_sensor={self._gpio_state_cache.get('box_push_sensor')}). "
                            f"Retry {retry_count}/{max_retries} after 1s"
                        )
                        await asyncio.sleep(1)
                    else:
                        self._error(
                            f"Failed to retract pusher after {max_retries} attempts - sensors not clear"
                        )
                        raise RuntimeError(
                            f"Failed to retract pusher after {max_retries} attempts - sensors still not clear"
                        )
        
        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Push retraction task cancelled")
            self._push_start_time = None
            raise
        except Exception as e:
            self.log.log("ERROR", f"Push retraction error: {e}")
            self._push_start_time = None
            raise

    async def _handle_box_detect(self, gpio: dict):
        if len(self._channel_eligible_tags) > 0:
            self.log.log(
                "SYSTEM",
                f"Channel eligible tags: {self._channel_eligible_tags}"
            )
            self._curr_tag = self._channel_eligible_tags.pop(0)
            tag_id = self._curr_tag[0]
            self._channel_eligible_tags.clear()
            self.log.log("MQTT", f"Current detected tag_id: {tag_id}")
        elif len(self._channel_tags) > 0:
            self.log.log(
                "WARNING",
                f"No target tag in {self._channel_eligible_tags}"
            )
            self._pusher_state = PusherStatus.IDLE
            self._channel_eligible_tags.clear()
            self._channel_tags.clear()
            return
        else:
            self.log.log("WARNING", "No tag_id received from MQTT")
            self._pusher_state = PusherStatus.IDLE
            self._channel_eligible_tags.clear()
            self._channel_tags.clear()
            return

        if (
            gpio["box_stop_sensor"] or
            gpio["box_fix_sensor"] or
            gpio["box_stopper"]
        ):
            self.log.log(
                "WARNING",
                f"Ignoring box because another box is present: "
                f"tag_id={tag_id}"
                f"product_code={self._target_product_id}"
            )
            self._pusher_state = PusherStatus.IDLE
            return

        self.log.log(
            "SYSTEM",
            f"Box detected: tag_id={tag_id} "
            f"product_code={self._target_product_id}"
        )

        if not (
            gpio["box_push_sensor"]
            and gpio["box_blocker"]
            and gpio["box_pusher"]
        ):
            self._pusher_state = PusherStatus.REQUIRED
            self._channel_eligible_tags.clear()
            self._channel_tags.clear()
            try:
                await self._set_gpio_output("box_blocker", True)
                self.log.log("SYSTEM", "Box blocked successfully")
            except Exception as e:
                self._error(f"Failed to set box_blocker: {e}")
                raise RuntimeError(
                    f"Failed to set box_blocker: {e}"
                ) from e
        else:
            self._pusher_state = PusherStatus.IDLE
            self._channel_eligible_tags.clear()
            self._channel_tags.clear()
            self.log.log(
                "WARNING",
                "Sensors in wrong state. Stop box blocking."
            )

    async def _cancel_pusher_task(self):
        if self._pusher_task and not self._pusher_task.done():
            self.log.log(
                "SYSTEM",
                "E-stop triggered, cancelling pusher task"
            )
            self._pusher_task.cancel()
            self._channel_tags.clear()
            self._channel_eligible_tags.clear()
            self._curr_tag = None
            try:
                await self._pusher_task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                self._error(f"Pusher task error during cancellation: {e}")
            finally:
                self._pusher_task = None
        else:
            self.log.log(
                "WARNING",
                "Pusher task cancellation requested but no active task found"
            )
        
        # Also cancel retraction task if active
        if self._retraction_task and not self._retraction_task.done():
            self.log.log("SYSTEM", "Cancelling active retraction task")
            self._retraction_task.cancel()
            try:
                await self._retraction_task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                self.log.log("ERROR", f"Retraction task error during cancellation: {e}")
            finally:
                self._retraction_task = None
                self._push_start_time = None

    async def _events_handler(self) -> None:
        """Handle GPIO events from GPIO service."""
        self.log.log("SYSTEM", "GPIO subscriber started")

        try:
            while not self._process_error_event.is_set():
                try:
                    # wait for next GPIO state with timeout
                    msg = await asyncio.wait_for(
                        self._zmq_gpio_sub.get(),
                        timeout=self._pusher_config.pusher_extend_time_s,
                    )
                except asyncio.TimeoutError:
                    self._error(
                        f"No GPIO state received for "
                        f"{self._pusher_config.pusher_extend_time_s}s, "
                        f"exiting subscriber",
                    )
                    raise

                if msg.category != "gpio_state":
                    self._error(
                        f"Unknown GPIO message category: {msg.category}"
                    )
                    raise RuntimeError(
                        f"Unknown GPIO message category: {msg.category}"
                    )

                gpio: dict[str, bool] = msg.payload
                prev_gpio = self._gpio_state_cache
                self._gpio_state_cache = gpio
                if not prev_gpio:
                    # Case 1: All sensors False
                    all_false = all(
                        not gpio[k]
                        for k in GPIO_KEYS
                    )

                    # Case 2: stopper + stop_sensor + fix_sensor are True,
                    # others False
                    fixed_state = (
                        gpio["box_stop_sensor"]
                        and gpio["box_fix_sensor"]
                        and not gpio["box_pusher"]
                        and not gpio["box_blocker"]
                        and not gpio["box_read_sensor"]
                        and not gpio["box_push_sensor"]
                        and not gpio["estop"]
                        and not gpio["high_limit"]
                        and not gpio["low_limit"]
                    )

                    if fixed_state:
                        self._pusher_state = PusherStatus.ADJUSTING
                        self._start_task(
                            self._handle_box_refix
                        )

                    elif not all_false:
                        true_gpios = [k for k in GPIO_KEYS if gpio[k]]
                        self._error(
                            f"Unexpected initial GPIO state. High GPIOs: "
                            f"{', '.join(true_gpios) if true_gpios else 'None'}"
                        )
                        raise RuntimeError(
                            f"Unexpected initial GPIO state. High GPIOs: "
                            f"{', '.join(true_gpios) if true_gpios else 'None'}"
                        )

                    # pass first message to get previous state
                    continue

                # Only estop button is critical here
                # high_limit and low_limit will not influence pusher operation
                if gpio["estop"]:
                    await self._cancel_pusher_task()
                    self._error("E-stop triggered")
                    raise RuntimeError("E-stop triggered")

                def _rising(
                    prev: dict[str, bool],
                    curr: dict[str, bool],
                    name: str
                ) -> bool:
                    return (
                        not prev.get(name)
                        and curr.get(name)
                    )

                def _falling(
                    prev: dict[str, bool],
                    curr: dict[str, bool],
                    name: str
                ) -> bool:
                    return (
                        prev.get(name)
                        and not curr.get(name)
                    )

                if _rising(prev_gpio, gpio, "box_read_sensor"):
                    self.log.log(
                        "SYSTEM",
                        "box read sensor rising detected"
                    )

                    if self._pusher_state == PusherStatus.IDLE:
                        self._pusher_state = PusherStatus.DETECTING
                    else:
                        self.log.log(
                            "WARNING",
                            "box_read_sensor falling during wrong state"
                        )

                if _falling(prev_gpio, gpio, "box_read_sensor"):
                    self.log.log(
                        "SYSTEM",
                        "box read sensor falling detected"
                    )

                    if self._pusher_state == PusherStatus.DETECTING:
                        self._start_task(
                            lambda: self._handle_box_detect(gpio)
                        )
                    else:
                        self.log.log(
                            "WARNING",
                            "box_read_sensor falling during wrong state"
                        )

                if _rising(prev_gpio, gpio, "box_push_sensor"):
                    self.log.log(
                        "SYSTEM",
                        "box push sensor rising detected"
                    )

                    if (
                        self._pusher_state == PusherStatus.REQUIRED
                        and not self._pusher_task
                    ):
                        # debounce delay
                        await asyncio.sleep(
                            self._pusher_config.debounce_delay_s
                        )

                        self._start_task(
                            lambda: self._handle_box_push(gpio)
                        )
                    else:
                        self.log.log(
                            "WARNING",
                            "box_push_sensor triggered during wrong state"
                        )

                if _rising(prev_gpio, gpio, "box_stop_sensor"):
                    self.log.log(
                        "SYSTEM",
                        "box stop sensor rising detected"
                    )

                    if self._pusher_state == PusherStatus.PUSHED:
                        # debounce delay
                        await asyncio.sleep(
                            self._pusher_config.debounce_delay_s
                        )

                        self._start_task(
                            lambda: self._handle_box_fix(gpio)
                        )
                    else:
                        self.log.log(
                            "WARNING",
                            "box_stop_sensor triggered during wrong state"
                        )

                if gpio.get("box_fix_sensor"):
                    if self._pusher_state == PusherStatus.STOPPED:
                        self._pusher_state = PusherStatus.FIXED

        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Events handler cancelled")
            raise
        except Exception as e:
            self._error(f"Events handler error: {e}")
            raise
        finally:
            self.log.log("SYSTEM", "Events handler stopped")

    async def _pusher_state_publisher(self) -> None:
        """Publish complete Pusher state periodically (every 1 second)."""
        self.log.log("SYSTEM", "Pusher state publisher started")

        try:
            while not self._shutdown_event.is_set():
                await self._publish_pusher_state()

                await asyncio.sleep(
                    self._pusher_config.state_publish_interval_s
                )

        except asyncio.CancelledError:
            self.log.log("SYSTEM", "Pusher state publisher stopped")
            raise

    def _channel_tags_serializable(self) -> list[dict]:
        """Convert channel tags from tuples to JSON-serializable dicts."""
        return [
            {
                "tag_id": tag_id,
                "timestamp": ts.isoformat(),
                "time_str": ts.strftime("%H:%M:%S"),
            }
            for tag_id, ts in self._channel_tags
        ]

    async def _publish_pusher_state(self) -> None:
        """Publish complete Pusher state as a single message.

        Message format:
        {
            "pusher_state":
                    "IDLE" | "REQUIRED" | "PUSHED"
                    | "FIXED" | "ERROR" | "OFFLINE",
            "box_ready": bool,
            "target_product_id": str,
            "error_reason": str,
            "tag_history": list[dict],  # For frontend monitoring
            "eligible_tags": list[str],  # For frontend monitoring
        }
        """
        if not self._zmq_main_pub:
            return

        try:
            payload = {
                "pusher_state": str(self._pusher_state),
                "box_ready": self._pusher_state == PusherStatus.FIXED,
                "target_product_id": self._target_product_id,
                "error_reason": self._error_reason,
                "tag_history": list(self._tag_history),
                "eligible_tags": list(self._eligible_tag_ids),
                "channel_tags": self._channel_tags_serializable()
            }

            msg = Message(
                sender="pusher",
                receiver="main_controller",
                protocol="state",
                category="pusher_state",
                payload=payload,
            )

            await self._zmq_main_pub.publish(msg)
        except Exception as e:
            self.log.log("ERROR", f"Error publishing Pusher state: {e}")

    def get_monitor_state(self) -> dict:
        """Return the live pusher state for the integrated web monitor.

        This is read directly from in-memory fields, replacing the separate
        ZeroMQ subscriber the standalone monitor used to run.  The
        ``box_read_sensor`` value is surfaced so the frontend can show a
        red / green indicator light for the box reader sensor.
        """
        return {
            "pusher_state": str(self._pusher_state),
            "box_ready": self._pusher_state == PusherStatus.FIXED,
            "target_product_id": self._target_product_id,
            "current_product_code": self._target_product_id,
            "error_reason": self._error_reason,
            "tag_history": list(self._tag_history),
            "eligible_tags": list(self._eligible_tag_ids),
            "channel_tags": self._channel_tags_serializable(),
            "pusher_gpio_states": self._gpio_state_cache,
        }

    async def _handle_command(self, request: Message) -> Message:
        """Handle incoming command from main controller.

        Args:
            request: Command request message

        Returns:
            Response message
        """
        self.log.log(
            "SYSTEM",
            f"Received command: category={request.category}, "
            f"payload={request.payload}",
        )

        def _err(msg: Message, err: str):
            return Message(
                sender="gpio",
                receiver=msg.sender,
                protocol=msg.protocol,
                category="error",
                payload={"error": err},
            )

        if request.category == "restart":
            self.log.log("SYSTEM", "Restart command received")
            self._restart_event.set()
            return Message(
                sender="pusher",
                receiver=request.sender,
                protocol="response",
                category=request.category,
                payload={"status": "restarting"},
            )

        # Validate category
        if request.category != "pusher_control":
            error_msg = f"Unknown category: {request.category}"
            self.log.log("ERROR", error_msg)
            return _err(request, error_msg)

        # Extract command
        if not request.payload or "cmd_payload" not in request.payload:
            error_msg = "Missing cmd_payload in request"
            self.log.log("ERROR", error_msg)
            return _err(request, error_msg)

        cmd_payload = request.payload["cmd_payload"]

        if cmd_payload.get("action"):
            command = cmd_payload["action"]
        elif cmd_payload.get("product_code"):
            command = cmd_payload["product_code"]
        else:
            command = None

        if not command:
            error_msg = "No legal value in cmd_payload"
            self.log.log("ERROR", error_msg)
            return _err(request, error_msg)

        # Process command
        try:
            if command == "release_box_stopper":
                ok = await self._set_gpio_output("box_stopper", False)
                if not ok:
                    return _err(request, error_msg)
                self._pusher_state = PusherStatus.IDLE
                self.log.log("SYSTEM", "Box grabbed")
                result = {"pusher_state": "released"}
            else:
                product_id = command
                if not product_id or not isinstance(product_id, str):
                    error_msg = "Missing recipe in cmd_payload"
                    self.log.log("ERROR", error_msg)
                    return _err(request, error_msg)
                self._target_product_id = product_id
                self.log.log(
                    "SYSTEM",
                    f"Recipe loaded, target_product_id: "
                    f"{self._target_product_id}"
                )
                result = {"pusher_state": "recipe_loaded"}

            return Message(
                sender="pusher",
                receiver=request.sender,
                protocol="response",
                category=request.category,
                payload={"status": "success", "result": result},
            )

        except Exception as e:
            error_msg = f"Command execution failed: {e}"
            self.log.log("ERROR", error_msg)
            return _err(request, error_msg)

    async def _handle_mqtt(self, msg: dict) -> dict:
        """
        Handle incoming MQTT messages.

        Expected msg format:
        {
            "topic": str,
            "data": dict
        }
        """
        try:
            topic = msg["topic"]
            data = msg["data"]

            if topic == self._pusher_config.rfid_topic:
                try:
                    tag_id = data.get("data")
                    if tag_id:
                        is_eligible = tag_id in self._eligible_tag_ids

                        # Add to tag history for frontend monitoring
                        tag_entry = {
                            "tag_id": tag_id,
                            "is_eligible": is_eligible,
                            "timestamp": datetime.now().isoformat(),
                            "time_str": datetime.now().strftime("%H:%M:%S")
                        }
                        self._tag_history.append(tag_entry)

                        self.log.log(
                            "MQTT",
                            f"RFID tag detected: {tag_id}, "
                            f"eligible: {is_eligible}",
                        )

                        # Add to channel tag lists if in DETECTING state
                        if self._pusher_state == PusherStatus.DETECTING:
                            self._channel_tags.append(
                                (tag_id, datetime.now())
                            )
                            if is_eligible:
                                self._channel_eligible_tags.append(
                                    (tag_id, datetime.now())
                                )
                                self.log.log(
                                    "MQTT",
                                    f"Start detecting, RFID tag {tag_id} "
                                    f"is eligible",
                                )
                            else:
                                self.log.log(
                                    "WARNING",
                                    f"Detected ineligible {tag_id} is "
                                    f"inside channel",
                                )

                except (AttributeError, TypeError) as e:
                    self.log.log(
                        "ERROR",
                        f"Invalid RFID payload: {e}, data={data}",
                    )

            return {}

        except Exception as e:
            self._error(f"MQTT handler unexpected error: {e}")
            return {}
