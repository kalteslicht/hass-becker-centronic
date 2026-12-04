"""Connection hub for the Becker Centronic USB stick.

Handles the serial (local USB) or TCP (ser2net) connection with automatic
reconnection, paces outgoing packets, parses incoming remote packets and
maintains the rolling increment counters via the unit store.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import socket
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from random import randrange
from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.dispatcher import async_dispatcher_send
from serial_asyncio_fast import open_serial_connection

from .const import (
    ATTR_CHANNEL,
    ATTR_COMMAND,
    ATTR_UNIT,
    CONF_CONNECTION,
    CONF_DEVICE_PATH,
    CONNECTION_SOCKET,
    DEFAULT_PORT,
    EVENT_REMOTE_PACKET,
    SIGNAL_CONNECTION,
    SIGNAL_PACKET,
)
from .protocol import (
    CLEARPOS_SEQUENCE,
    DEFAULT_TRAIN_VARIANT,
    INCREMENT_WINDOW,
    REMOVE_SEQUENCE,
    TRAIN_MASTER_SEQUENCE,
    TRAIN_SEQUENCES,
    Command,
    PacketParser,
    ReceivedPacket,
    encode_packet,
)
from .storage import UnitStore

_LOGGER = logging.getLogger(__name__)

# Minimum gap between transmitted packets. The stick/receivers drop or garble
# commands when packets are sent back-to-back (root cause of instability in
# upstream pybecker, which used a 0.01 s loop).
TX_GAP = 0.3
# Hold off transmissions briefly after RF receive traffic.
RX_HOLDOFF = 0.3

CONNECT_TIMEOUT = 10.0
RECONNECT_BACKOFF_MAX = 60.0
QUEUE_SIZE = 100
RECENT_PACKETS = 50

# Resync before the next frame could fall outside the receiver's acceptance
# window; the headroom covers frames the receiver missed (RF, dropped link).
RESYNC_GAP = INCREMENT_WINDOW - 9
# Five HALTs 0.5-0.9 s apart make receivers adopt the counter (proven with Roto
# covers by the previous integration; three quick HALTs are not enough there).
RESYNC_FRAMES = 5
# Bounds (seconds) of the spacing between a receiver's consecutive resync
# frames. Several covers' resyncs are interleaved, but each cover's own frames
# stay within these bounds, so at most RESYNC_PERIOD_MAX / TX_GAP covers share
# one interleaved series.
RESYNC_PERIOD_MIN = 0.5
RESYNC_PERIOD_MAX = 0.9
# Commands arriving within this time of a command that needs a resync are
# planned together, so their resyncs can be interleaved (HomeKit scenes and
# automations fire all covers within a few milliseconds).
BATCH_WINDOW = 0.3


class CannotConnect(HomeAssistantError):
    """Raised when the connection to the stick cannot be established."""


async def async_open_connection(
    config: dict[str, Any],
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Open a stream connection to the stick (serial or TCP)."""
    if config.get(CONF_CONNECTION) == CONNECTION_SOCKET:
        host = config["host"]
        port = config.get("port", DEFAULT_PORT)
        try:
            async with asyncio.timeout(CONNECT_TIMEOUT):
                reader, writer = await asyncio.open_connection(host, port)
        except (TimeoutError, OSError) as err:
            raise CannotConnect(f"Cannot connect to {host}:{port}: {err}") from err
        _enable_keepalive(writer)
        return reader, writer

    device = config[CONF_DEVICE_PATH]
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            reader, writer = await open_serial_connection(url=device, baudrate=115200)
    except (TimeoutError, OSError, ValueError) as err:
        raise CannotConnect(f"Cannot open serial port {device}: {err}") from err
    return reader, writer


def _enable_keepalive(writer: asyncio.StreamWriter) -> None:
    """Enable TCP keepalive to detect half-dead ser2net connections."""
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    with contextlib.suppress(OSError):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        # Platform dependent fine tuning (Linux: TCP_KEEPIDLE, macOS: TCP_KEEPALIVE)
        for name, value in (
            ("TCP_KEEPIDLE", 30),
            ("TCP_KEEPALIVE", 30),
            ("TCP_KEEPINTVL", 10),
            ("TCP_KEEPCNT", 3),
        ):
            option = getattr(socket, name, None)
            if option is not None:
                with contextlib.suppress(OSError):
                    sock.setsockopt(socket.IPPROTO_TCP, option, value)


async def async_test_connection(config: dict[str, Any]) -> None:
    """Try to open and close a connection (used by the config flow)."""
    reader, writer = await async_open_connection(config)
    writer.close()
    with contextlib.suppress(Exception):
        await writer.wait_closed()


class BeckerHub:
    """Manages the connection to one Centronic USB stick."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry_id: str,
        config: dict[str, Any],
        store: UnitStore,
    ) -> None:
        """Initialize the hub."""
        self._hass = hass
        self._entry_id = entry_id
        self._config = config
        self.store = store
        self._parser = PacketParser()
        # Packets with the minimum time (seconds) since the previous frame on
        # air before them and the minimum time to the next frame after them
        self._queue: asyncio.Queue[tuple[bytes, float, float]] = asyncio.Queue(
            maxsize=QUEUE_SIZE
        )
        # Commands collected for planning together (see BATCH_WINDOW)
        self._batch: list[_Request] = []
        self._batch_handle: asyncio.TimerHandle | None = None
        # Loop time of the last frame queued per (unit, channel)
        self._last_command: dict[tuple[int, int], float] = {}
        self._runner: asyncio.Task | None = None
        self._closed = False
        self._connected = False
        self._last_tx_time = float("-inf")
        self._next_tx_time = 0.0
        self.recent_packets: deque[dict[str, Any]] = deque(maxlen=RECENT_PACKETS)

    @property
    def connected(self) -> bool:
        """Return if the stick is currently connected."""
        return self._connected

    @property
    def signal_packet(self) -> str:
        """Dispatcher signal for received packets."""
        return SIGNAL_PACKET.format(self._entry_id)

    @property
    def signal_connection(self) -> str:
        """Dispatcher signal for connection state changes."""
        return SIGNAL_CONNECTION.format(self._entry_id)

    async def async_start(self) -> None:
        """Start the connection runner after an initial connect check."""
        # Fail setup fast if the stick is not reachable at all
        await async_test_connection(self._config)
        self._runner = self._hass.async_create_background_task(
            self._run(), name="becker_centronic connection runner"
        )

    async def async_stop(self) -> None:
        """Stop the hub and persist counters."""
        self._closed = True
        # Release callers waiting for a batch; its frames are not sent anymore
        self._flush_batch()
        if self._runner is not None:
            self._runner.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._runner
            self._runner = None
        await self.store.async_save_now()

    def _set_connected(self, connected: bool) -> None:
        if connected == self._connected:
            return
        self._connected = connected
        if connected:
            _LOGGER.info("Connected to Becker Centronic stick")
        else:
            _LOGGER.warning("Connection to Becker Centronic stick lost")
        async_dispatcher_send(self._hass, self.signal_connection, connected)

    async def _run(self) -> None:
        """Run the connection loop: connect, pump data, reconnect on failure."""
        backoff = 1.0
        while not self._closed:
            try:
                reader, writer = await async_open_connection(self._config)
            except CannotConnect as err:
                self._set_connected(False)
                _LOGGER.debug("Connect failed (%s), retry in %.0f s", err, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, RECONNECT_BACKOFF_MAX)
                continue

            backoff = 1.0
            self._parser.reset()
            self._set_connected(True)
            sender = self._hass.async_create_background_task(
                self._sender(writer), name="becker_centronic sender"
            )
            try:
                while True:
                    data = await reader.read(256)
                    if not data:
                        raise ConnectionResetError("Connection closed by peer")
                    self._hold_off_tx()
                    for packet in self._parser.feed(data):
                        self._handle_packet(packet)
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001 - any I/O error triggers reconnect
                _LOGGER.debug("Connection error: %s", err)
            finally:
                sender.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await sender
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
            self._set_connected(False)
            await asyncio.sleep(1)

    def _hold_off_tx(self) -> None:
        loop_time = self._hass.loop.time()
        self._next_tx_time = max(self._next_tx_time, loop_time + RX_HOLDOFF)

    async def _sender(self, writer: asyncio.StreamWriter) -> None:
        """Send queued packets with enforced pacing."""
        while True:
            packet, gap_before, gap_after = await self._queue.get()
            try:
                self._next_tx_time = max(
                    self._next_tx_time, self._last_tx_time + gap_before
                )
                while (delay := self._next_tx_time - self._hass.loop.time()) > 0:
                    await asyncio.sleep(delay)
                writer.write(packet)
                await writer.drain()
                self._last_tx_time = self._hass.loop.time()
                self._next_tx_time = self._last_tx_time + max(TX_GAP, gap_after)
                _LOGGER.debug("Sent packet: %s", packet)
            finally:
                self._queue.task_done()

    def _handle_packet(self, packet: ReceivedPacket) -> None:
        """Dispatch a received remote packet."""
        _LOGGER.debug(
            "Received packet: unit_id: %s, channel: %s, command: %s, packet: %s",
            packet.unit_id,
            packet.channel,
            packet.command_name or f"0x{packet.command:02X}",
            packet.raw,
        )
        self._record_packet("rx", packet.unit_id, packet.channel, packet.command_name)
        async_dispatcher_send(self._hass, self.signal_packet, packet)
        event_data = {
            ATTR_UNIT: packet.unit_id,
            ATTR_CHANNEL: packet.channel,
            ATTR_COMMAND: packet.command_name or f"0x{packet.command:02X}",
        }
        self._hass.bus.async_fire(EVENT_REMOTE_PACKET, event_data)

    def _record_packet(
        self, direction: str, unit: Any, channel: Any, command: Any
    ) -> None:
        self.recent_packets.append(
            {
                "time": datetime.now(UTC).isoformat(),
                "direction": direction,
                "unit": unit,
                "channel": channel,
                "command": command,
            }
        )

    # ---------------------------------------------------------------- sending

    async def async_send_sequence(
        self,
        unit: int,
        channel: int,
        commands: Iterable[Command],
        *,
        resync_if_needed: bool = True,
        resync_after_idle: float = 0.0,
    ) -> float:
        """Queue commands, resyncing the receiver first if needed.

        A resync is needed when the counter has run too far ahead of the
        channel's last frame, or when the channel has had no frame for more
        than `resync_after_idle` seconds (0 disables the idle check): receivers
        on low battery stop taking isolated frames after a quiet period and
        accept again only after the resync series.

        Commands that need a resync, and everything arriving shortly after
        them, are planned together so several covers' resyncs share the air.
        Returns the planned delay (seconds) until the first command frame goes
        on air, for callers that time a later stop from the start of travel.
        """
        commands = tuple(commands)
        key = (unit, channel)
        self._ensure_unit_seeded(unit)
        if not resync_if_needed:
            # Pairing and maintenance: behind anything already collected
            self._flush_batch()
            self._queue_frames([(key, command, TX_GAP, TX_GAP) for command in commands])
            return 0.0
        now = self._hass.loop.time()
        resync = self._needs_resync(unit, channel) or self._is_idle(
            key, now, resync_after_idle
        )
        self._last_command[key] = now
        if not resync and not self._batch:
            self._queue_frames([(key, command, TX_GAP, TX_GAP) for command in commands])
            return 0.0
        return await self._collect(_Request(key, commands, resync))

    async def _collect(self, request: _Request) -> float:
        """Add a request to the batch being collected, return its delay."""
        request.planned = self._hass.loop.create_future()
        self._batch.append(request)
        if self._batch_handle is None:
            self._batch_handle = self._hass.loop.call_later(
                BATCH_WINDOW, self._flush_batch
            )
        return await request.planned

    def _ensure_unit_seeded(self, unit: int) -> None:
        if not self.store.is_configured(unit):
            _LOGGER.info("Initializing unit %s with a fresh increment", unit)
            self.store.seed_unit(unit)

    def _needs_resync(self, unit: int, channel: int) -> bool:
        gap = self.store.channel_gap(unit, channel)
        if gap is not None and gap <= RESYNC_GAP:
            return False
        _LOGGER.info(
            "Unit %s channel %s: counter is %s ahead of the last frame on this "
            "channel, resyncing the receiver",
            unit,
            channel,
            "an unknown amount" if gap is None else gap,
        )
        return True

    def _is_idle(self, key: tuple[int, int], now: float, threshold: float) -> bool:
        if threshold <= 0:
            return False
        last = self._last_command.get(key)
        if last is not None and now - last <= threshold:
            return False
        _LOGGER.info(
            "Unit %s channel %s: %s, resyncing the receiver",
            *key,
            "no command since start"
            if last is None
            else f"no command for {(now - last) / 60:.0f} min",
        )
        return True

    def _flush_batch(self) -> None:
        """Plan the collected commands and queue their frames."""
        if self._batch_handle is not None:
            self._batch_handle.cancel()
            self._batch_handle = None
        batch, self._batch = self._batch, []
        if not batch:
            return
        frames, offsets = _plan(batch)
        try:
            self._queue_frames(frames)
        except HomeAssistantError as err:
            for request in batch:
                request.planned.set_exception(err)
            return
        for request in batch:
            request.planned.set_result(offsets.get(id(request), 0.0))

    def _queue_frames(self, frames: list[_Frame]) -> None:
        """Encode frames with the next increments and queue them in order.

        Each frame carries the minimum time since the previous frame on air
        and the minimum time to the next one. Increments are taken channel by
        channel, so the frames of one channel get consecutive increments even
        when they are interleaved on air with other channels' frames.
        """
        channel_order = list(dict.fromkeys(key for key, *_ in frames))
        increments: dict[int, int] = {}
        for index in sorted(
            range(len(frames)), key=lambda i: (channel_order.index(frames[i][0]), i)
        ):
            increments[index] = self.store.take_increment(*frames[index][0])
        for index, ((unit, channel), command, gap_before, gap_after) in enumerate(
            frames
        ):
            packet = encode_packet(
                self.store.unit_code(unit), increments[index], channel, command
            )
            try:
                self._queue.put_nowait((packet, gap_before, gap_after))
            except asyncio.QueueFull as err:
                raise HomeAssistantError(
                    "Becker Centronic command queue is full; "
                    "the stick seems unresponsive"
                ) from err
            self._last_command[(unit, channel)] = self._hass.loop.time()
            self._record_packet("tx", unit, channel, command.name.lower())

    # Cover commands

    async def async_move_up(
        self, unit: int, channel: int, *, resync_after_idle: float = 0.0
    ) -> float:
        """Move the cover up."""
        return await self.async_send_sequence(
            unit, channel, (Command.UP,), resync_after_idle=resync_after_idle
        )

    async def async_move_down(
        self, unit: int, channel: int, *, resync_after_idle: float = 0.0
    ) -> float:
        """Move the cover down."""
        return await self.async_send_sequence(
            unit, channel, (Command.DOWN,), resync_after_idle=resync_after_idle
        )

    async def async_halt(
        self, unit: int, channel: int, *, resync_after_idle: float = 0.0
    ) -> float:
        """Stop the cover."""
        return await self.async_send_sequence(
            unit, channel, (Command.HALT,), resync_after_idle=resync_after_idle
        )

    async def async_move_up_intermediate(
        self, unit: int, channel: int, *, resync_after_idle: float = 0.0
    ) -> float:
        """Move the cover to the upper intermediate (ventilation) position."""
        return await self.async_send_sequence(
            unit,
            channel,
            (Command.UP_INTERMEDIATE,),
            resync_after_idle=resync_after_idle,
        )

    async def async_move_down_intermediate(
        self, unit: int, channel: int, *, resync_after_idle: float = 0.0
    ) -> float:
        """Move the cover to the lower intermediate (sun protection) position."""
        return await self.async_send_sequence(
            unit,
            channel,
            (Command.DOWN_INTERMEDIATE,),
            resync_after_idle=resync_after_idle,
        )

    # Pairing and maintenance

    async def _async_wait_sent(self) -> None:
        """Wait until all queued packets have been transmitted."""
        self._flush_batch()
        try:
            async with asyncio.timeout(30):
                await self._queue.join()
        except TimeoutError as err:
            raise HomeAssistantError(
                "Timeout while sending commands; the stick seems disconnected"
            ) from err

    async def async_train(
        self, unit: int, channel: int, variant: str = DEFAULT_TRAIN_VARIANT
    ) -> None:
        """Send a TRAIN (pair) sequence while the receiver is in pairing mode."""
        sequence = TRAIN_SEQUENCES[variant]
        await self.async_send_sequence(
            unit, channel, sequence, resync_if_needed=False
        )
        self.store.set_configured(unit)
        # Wait until the sequence has actually been transmitted
        await self._async_wait_sent()

    async def async_unpair(self, unit: int, channel: int) -> None:
        """Send a REMOVE sequence while the receiver is in pairing mode."""
        await self.async_send_sequence(
            unit, channel, REMOVE_SEQUENCE, resync_if_needed=False
        )
        await self._async_wait_sent()

    async def async_train_master(self, unit: int, channel: int) -> None:
        """Register the stick as master sender (TRAINMASTER)."""
        await self.async_send_sequence(
            unit, channel, TRAIN_MASTER_SEQUENCE, resync_if_needed=False
        )
        self.store.set_configured(unit)
        await self._async_wait_sent()

    async def async_clear_position(self, unit: int, channel: int) -> None:
        """Send a CLEARPOS sequence (clears end positions in the receiver)."""
        await self.async_send_sequence(
            unit, channel, CLEARPOS_SEQUENCE, resync_if_needed=False
        )
        await self._async_wait_sent()

    async def async_resync(self, unit: int, channel: int) -> None:
        """Force the receiver to re-adopt the current increment.

        Repeating a command makes the receiver accept the sender's current
        increment (documented in centronic TECHNICAL.md for 3 repeats; Roto
        receivers need 5 spaced out).
        """
        self._ensure_unit_seeded(unit)
        key = (unit, channel)
        self._last_command[key] = self._hass.loop.time()
        await self._collect(_Request(key, (), resync=True))


# A planned frame: (unit, channel), command, gap before, gap after (seconds)
type _Frame = tuple[tuple[int, int], Command, float, float]


@dataclass
class _Request:
    """Commands for one channel, collected for planning."""

    key: tuple[int, int]
    commands: tuple[Command, ...]
    resync: bool
    planned: asyncio.Future[float] = field(init=False)


@dataclass
class _Channel:
    """All requests of one channel within a batch."""

    resync: bool = False
    commands: list[tuple[_Request, Command]] = field(default_factory=list)


def _plan(batch: list[_Request]) -> tuple[list[_Frame], dict[int, float]]:
    """Plan the frames of a batch and each request's delay to its command.

    Channels without a resync get their commands first. Channels that need a
    resync follow in waves of interleaved series: each round sends one HALT per
    channel of the wave, the round after the fifth sends each channel's first
    command, and its further commands follow the wave. Frames are encoded in
    this order, so each channel's series gets consecutive counters, and its own
    frames stay RESYNC_PERIOD_MIN to RESYNC_PERIOD_MAX apart.
    """
    channels: dict[tuple[int, int], _Channel] = {}
    for request in batch:
        channel = channels.setdefault(request.key, _Channel())
        channel.resync |= request.resync
        channel.commands.extend((request, command) for command in request.commands)

    frames: list[_Frame] = []
    offsets: dict[int, float] = {}
    elapsed = 0.0

    def emit(
        key: tuple[int, int],
        command: Command,
        gap_before: float,
        request: _Request | None = None,
    ) -> None:
        nonlocal elapsed
        elapsed += gap_before
        if request is not None:
            offsets.setdefault(id(request), elapsed)
        frames.append((key, command, gap_before, TX_GAP))

    for key, channel in channels.items():
        if not channel.resync:
            for request, command in channel.commands:
                emit(key, command, TX_GAP, request)

    resyncing = [key for key, channel in channels.items() if channel.resync]
    width = max(1, int(RESYNC_PERIOD_MAX / TX_GAP + 1e-9))
    for start in range(0, len(resyncing), width):
        wave = resyncing[start : start + width]
        _LOGGER.debug(
            "Resync calls for unit/channel %s (%d each)",
            ", ".join(f"{unit}/{channel}" for unit, channel in wave),
            RESYNC_FRAMES,
        )
        carry = 0.0
        period = 0.0
        for round_index in range(RESYNC_FRAMES + 1):
            # 0.5 to 0.9 seconds between a receiver's calls (works with Roto
            # covers); a wide wave needs at least TX_GAP per channel
            period = max(randrange(5, 10) / 10, len(wave) * TX_GAP)
            for position, key in enumerate(wave):
                if round_index == 0 and position == 0:
                    gap = period  # quiet air towards frames before the wave
                else:
                    gap = period / len(wave)
                if round_index < RESYNC_FRAMES:
                    emit(key, Command.HALT, gap + carry)
                    carry = 0.0
                elif commands := channels[key].commands:
                    request, command = commands[0]
                    emit(key, command, gap + carry, request)
                    carry = 0.0
                else:
                    carry += gap  # no command: keep the others' spacing
        if carry:
            # The wave ends with a HALT: quiet air after it as well
            frame_key, command, gap_before, _ = frames[-1]
            frames[-1] = (frame_key, command, gap_before, period)
        for key in wave:
            for request, command in channels[key].commands[1:]:
                emit(key, command, TX_GAP, request)
    return frames, offsets
