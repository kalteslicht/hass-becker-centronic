"""End-to-end setup test with a mocked stick connection."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.config_entries import ConfigEntryState, ConfigSubentryData
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.becker_centronic.const import DOMAIN
from custom_components.becker_centronic.protocol import (
    DEFAULT_TRAIN_VARIANT,
    REMOVE_SEQUENCE,
    TRAIN_SEQUENCES,
    Command,
    encode_packet,
)

SOCKET_DATA = {"connection": "socket", "host": "pi.local", "port": 5000}

COVER_SUBENTRY = ConfigSubentryData(
    data={
        "unit": 1,
        "channel": 2,
        "device_class": "shutter",
        "tilt_mode": "intermediate",
        "track_intermediate": True,
        "intermediate_position_up": 25,
        "intermediate_position_down": 75,
        "tilt_time_blind": 0.3,
        "travelling_time_up": 20.0,
        "travelling_time_down": 20.0,
        "resync_after_idle": 0,
    },
    subentry_id="coversub1",
    subentry_type="cover",
    title="Kitchen",
    unique_id="1:2",
)


@pytest.fixture
def mock_stick():
    """Mock the stream connection to the stick."""
    reader = asyncio.StreamReader()  # never fed -> read() stays pending
    writer = MagicMock()
    writer.drain = AsyncMock()
    writer.wait_closed = AsyncMock()
    writer.get_extra_info = MagicMock(return_value=None)
    with patch(
        "custom_components.becker_centronic.hub.async_open_connection",
        side_effect=lambda config: (reader, writer),
    ):
        yield reader, writer


async def _wait_for_write(
    writer, minimum_calls: int = 1, attempts: int = 50
) -> None:
    for _ in range(attempts):
        if writer.write.call_count >= minimum_calls:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"Expected {minimum_calls} writes, got {writer.write.call_count}"
    )


async def _setup_entry(
    hass: HomeAssistant,
    hass_storage: dict,
    channels: dict[str, int] | None = None,
    subentries: list[ConfigSubentryData] | None = None,
) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        data=SOCKET_DATA,
        title="Stick",
        entry_id="test_stick",
        unique_id="pi.local:5000",
        subentries_data=subentries or [COVER_SUBENTRY],
    )
    # Pre-configure unit 1, with channel 2 in sync unless told otherwise
    hass_storage[f"{DOMAIN}.test_stick"] = {
        "version": 1,
        "data": {
            "units": {
                "1": {
                    "code": "1737B",
                    "increment": 100,
                    "configured": True,
                    "channels": {"2": 99} if channels is None else channels,
                },
            }
        },
    }
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    return entry


async def test_setup_creates_entities_and_sends_commands(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """Entry setup creates cover + button entities and commands hit the wire."""
    _reader, writer = mock_stick
    entry = await _setup_entry(hass, hass_storage)
    assert entry.state is ConfigEntryState.LOADED

    state = hass.states.get("cover.kitchen")
    assert state is not None
    assert state.attributes["unit"] == 1
    assert state.attributes["channel"] == 2

    assert hass.states.get("button.kitchen_resync") is not None

    await hass.services.async_call(
        "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    await _wait_for_write(writer)
    expected = encode_packet("1737B", 100, 2, Command.UP)
    assert writer.write.call_args.args[0] == expected

    assert hass.states.get("cover.kitchen").state == "opening"

    assert await hass.config_entries.async_unload(entry.entry_id)
    assert entry.state is ConfigEntryState.NOT_LOADED


async def test_value_template_sets_position(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """A value template overrides the cover position."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        data=SOCKET_DATA,
        title="Stick",
        entry_id="test_stick",
        unique_id="pi.local:5000",
        subentries_data=[
            ConfigSubentryData(
                data={
                    "unit": 1,
                    "channel": 3,
                    "device_class": "window",
                    "tilt_mode": "none",
                    "track_intermediate": False,
                    "intermediate_position_up": 25,
                    "intermediate_position_down": 75,
                    "tilt_time_blind": 0.3,
                    "value_template": "{{ 42 }}",
                },
                subentry_id="coversub2",
                subentry_type="cover",
                title="Roof window",
                unique_id="1:3",
            )
        ],
    )
    hass_storage[f"{DOMAIN}.test_stick"] = {
        "version": 1,
        "data": {
            "units": {"1": {"code": "1737B", "increment": 5, "configured": True}}
        },
    }
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    state = hass.states.get("cover.roof_window")
    assert state is not None
    assert state.attributes["current_position"] == 42


@pytest.fixture
def no_resync_delay():
    """Skip the 0.5-0.9 s pauses of the resync ritual."""
    with patch("custom_components.becker_centronic.hub.randrange", return_value=0):
        yield


async def test_resync_service(
    hass: HomeAssistant, hass_storage: dict, mock_stick, no_resync_delay
) -> None:
    """The resync entity service sends HALT five times."""
    _reader, writer = mock_stick
    await _setup_entry(hass, hass_storage)

    await hass.services.async_call(
        DOMAIN, "resync", {"entity_id": "cover.kitchen"}, blocking=True
    )
    await _wait_for_write(writer, minimum_calls=5)
    sent = [call.args[0] for call in writer.write.call_args_list]
    assert sent == [
        encode_packet("1737B", increment, 2, Command.HALT)
        for increment in range(100, 105)
    ]


@pytest.mark.parametrize("channels", [{"2": 40, "3": 99}, {}])
async def test_command_resyncs_receiver_first_when_out_of_window(
    hass: HomeAssistant, hass_storage: dict, mock_stick, no_resync_delay, channels
) -> None:
    """Sibling traffic (or unknown history) on a shared unit triggers a resync."""
    _reader, writer = mock_stick
    await _setup_entry(hass, hass_storage, channels=channels)

    await hass.services.async_call(
        "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    await _wait_for_write(writer, minimum_calls=6)
    sent = [call.args[0] for call in writer.write.call_args_list]
    assert sent == [
        *(
            encode_packet("1737B", increment, 2, Command.HALT)
            for increment in range(100, 105)
        ),
        encode_packet("1737B", 105, 2, Command.UP),
    ]


def _record_writes(writer) -> list[tuple[float, bytes]]:
    loop = asyncio.get_running_loop()
    sent: list[tuple[float, bytes]] = []
    writer.write.side_effect = lambda packet: sent.append((loop.time(), packet))
    return sent


async def test_resync_halts_keep_quiet_air_towards_other_covers(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """Frames of other covers queued ahead do not squeeze a resync's HALTs on air."""
    _reader, writer = mock_stick
    sent = _record_writes(writer)
    office = ConfigSubentryData(
        data={**COVER_SUBENTRY["data"], "channel": 3},
        subentry_id="coversub3",
        subentry_type="cover",
        title="Office",
        unique_id="1:3",
    )
    await _setup_entry(
        hass,
        hass_storage,
        channels={"2": 40, "3": 99},
        subentries=[COVER_SUBENTRY, office],
    )

    with (
        patch("custom_components.becker_centronic.hub.TX_GAP", 0.05),
        patch("custom_components.becker_centronic.hub.randrange", return_value=2),
    ):
        # Two frames for the office cover are still waiting to be sent ...
        for _ in range(2):
            await hass.services.async_call(
                "cover", "stop_cover", {"entity_id": "cover.office"}, blocking=True
            )
        # ... when the kitchen cover needs a resync before its command
        await hass.services.async_call(
            "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
        )
        await hass.services.async_call(
            "cover", "stop_cover", {"entity_id": "cover.office"}, blocking=True
        )
        await _wait_for_write(writer, minimum_calls=9)

    assert [packet for _, packet in sent] == [
        encode_packet("1737B", 100, 3, Command.HALT),
        encode_packet("1737B", 101, 3, Command.HALT),
        *(
            encode_packet("1737B", increment, 2, Command.HALT)
            for increment in range(102, 107)
        ),
        encode_packet("1737B", 107, 2, Command.UP),
        encode_packet("1737B", 108, 3, Command.HALT),
    ]
    gaps = [b - a for (a, _), (b, _) in zip(sent, sent[1:])]
    # randrange 2 -> 0.2 s of quiet air on both sides of every resync HALT,
    # towards the office cover's frame before the first one as well
    assert min(gaps[1:7]) >= 0.19
    # plain frames keep the plain gap
    assert max(gaps[0], gaps[7]) < 0.19


async def test_command_right_after_resync_follows_its_halts(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """A press during a resync goes on air after the HALTs, with quiet air."""
    _reader, writer = mock_stick
    sent = _record_writes(writer)
    await _setup_entry(hass, hass_storage)

    with (
        patch("custom_components.becker_centronic.hub.TX_GAP", 0.05),
        patch("custom_components.becker_centronic.hub.randrange", return_value=2),
    ):
        await hass.services.async_call(
            DOMAIN, "resync", {"entity_id": "cover.kitchen"}, blocking=True
        )
        await hass.services.async_call(
            "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
        )
        await _wait_for_write(writer, minimum_calls=6)

    assert [packet for _, packet in sent] == [
        *(
            encode_packet("1737B", increment, 2, Command.HALT)
            for increment in range(100, 105)
        ),
        encode_packet("1737B", 105, 2, Command.UP),
    ]
    assert sent[-1][0] - sent[-2][0] >= 0.19


async def test_resync_button_follows_connection(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """The resync button becomes available once the stick connects."""
    await _setup_entry(hass, hass_storage)
    for _ in range(50):
        if hass.states.get("button.kitchen_resync").state != "unavailable":
            break
        await asyncio.sleep(0.05)
    assert hass.states.get("button.kitchen_resync").state != "unavailable"


# ------------------------------------------------------------- idle resync

IDLE_SUBENTRY = ConfigSubentryData(
    data={
        key: value
        for key, value in COVER_SUBENTRY["data"].items()
        if key != "resync_after_idle"
    },
    subentry_id="coversub1",
    subentry_type="cover",
    title="Kitchen",
    unique_id="1:2",
)


def _cover(channel: int, title: str, **settings) -> ConfigSubentryData:
    return ConfigSubentryData(
        data={
            **{
                key: value
                for key, value in COVER_SUBENTRY["data"].items()
                if key != "resync_after_idle"
            },
            "channel": channel,
            **settings,
        },
        subentry_id=f"cover{channel}",
        subentry_type="cover",
        title=title,
        unique_id=f"1:{channel}",
    )


async def _sent_after_settling(writer, minimum_calls: int) -> list[bytes]:
    """Wait for the expected writes, then make sure no further frame follows."""
    await _wait_for_write(writer, minimum_calls=minimum_calls)
    await asyncio.sleep(0.3)
    return [call.args[0] for call in writer.write.call_args_list]


def _halts(channel: int, first: int) -> list[bytes]:
    return [
        encode_packet("1737B", increment, channel, Command.HALT)
        for increment in range(first, first + 5)
    ]


@pytest.fixture
def fast_air():
    """Shorten frame gaps and resync spacing to keep the tests fast."""
    with (
        patch("custom_components.becker_centronic.hub.TX_GAP", 0.05),
        patch("custom_components.becker_centronic.hub.randrange", return_value=1),
    ):
        yield


async def test_first_command_after_start_resyncs_by_default(
    hass: HomeAssistant, hass_storage: dict, mock_stick, fast_air
) -> None:
    """A cover without the setting resyncs before its first command."""
    _reader, writer = mock_stick
    entry = await _setup_entry(hass, hass_storage, subentries=[IDLE_SUBENTRY])

    await hass.services.async_call(
        "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    # A command within the idle time is sent as it is
    await hass.services.async_call(
        "cover", "stop_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )

    assert await _sent_after_settling(writer, minimum_calls=7) == [
        *_halts(2, 100),
        encode_packet("1737B", 105, 2, Command.UP),
        encode_packet("1737B", 106, 2, Command.HALT),
    ]
    store = entry.runtime_data.store
    assert store.current_increment(1) == 107
    assert store.channel_gap(1, 2) == 1


async def test_command_after_idle_time_resyncs_again(
    hass: HomeAssistant, hass_storage: dict, mock_stick, fast_air
) -> None:
    """After the idle time the next command is preceded by a resync again."""
    _reader, writer = mock_stick
    entry = await _setup_entry(
        hass, hass_storage, subentries=[_cover(2, "Kitchen", resync_after_idle=5)]
    )
    hub = entry.runtime_data

    await hass.services.async_call(
        "cover", "close_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    await _wait_for_write(writer, minimum_calls=6)
    # Four minutes later: still within the idle time
    hub._last_command[(1, 2)] -= 240
    await hass.services.async_call(
        "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    await _wait_for_write(writer, minimum_calls=7)
    # Six minutes later: idle
    hub._last_command[(1, 2)] -= 360
    await hass.services.async_call(
        "cover", "close_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )

    assert await _sent_after_settling(writer, minimum_calls=13) == [
        *_halts(2, 100),
        encode_packet("1737B", 105, 2, Command.DOWN),
        encode_packet("1737B", 106, 2, Command.UP),
        *_halts(2, 107),
        encode_packet("1737B", 112, 2, Command.DOWN),
    ]


async def test_idle_resync_off_sends_plain_commands(
    hass: HomeAssistant, hass_storage: dict, mock_stick, fast_air
) -> None:
    """With the setting at 0 only the counter guard resyncs, as before."""
    _reader, writer = mock_stick
    await _setup_entry(hass, hass_storage)

    await hass.services.async_call(
        "cover", "open_cover", {"entity_id": "cover.kitchen"}, blocking=True
    )
    assert await _sent_after_settling(writer, minimum_calls=1) == [
        encode_packet("1737B", 100, 2, Command.UP)
    ]


async def test_covers_commanded_together_resync_side_by_side(
    hass: HomeAssistant, hass_storage: dict, mock_stick, fast_air
) -> None:
    """Idle covers commanded together get interleaved resyncs.

    Waves of up to three covers: each cover keeps consecutive counters for
    its five HALTs and its command, and a cover that was used recently goes
    first without a resync.
    """
    _reader, writer = mock_stick
    sent = _record_writes(writer)
    covers = [
        _cover(1, "East"),
        _cover(4, "Mara"),
        _cover(3, "Bath"),
        _cover(2, "West"),
        _cover(5, "Hall", resync_after_idle=0),
    ]
    channels = {"1": 99, "2": 99, "3": 99, "4": 99, "5": 99}
    entry = await _setup_entry(hass, hass_storage, channels=channels, subentries=covers)

    with (
        patch("custom_components.becker_centronic.hub.TX_GAP", 0.3),
        # 0.5 s between a lone cover's calls, the wave of three needs 0.9 s
        patch("custom_components.becker_centronic.hub.randrange", return_value=5),
    ):
        await asyncio.gather(
            *(
                hass.services.async_call(
                    "cover",
                    "open_cover",
                    {"entity_id": f"cover.{name}"},
                    blocking=True,
                )
                for name in ("east", "mara", "bath", "west", "hall")
            )
        )
        await _wait_for_write(writer, minimum_calls=25, attempts=300)

    def frame(increment: int, channel: int, command: Command) -> bytes:
        return encode_packet("1737B", increment, channel, command)

    # Hall needs no resync and goes first; then East, Mara and Bath side by
    # side with counter blocks 101-106, 107-112, 113-118; then West alone
    wave = []
    for round_index in range(5):
        wave += [
            frame(101 + round_index, 1, Command.HALT),
            frame(107 + round_index, 4, Command.HALT),
            frame(113 + round_index, 3, Command.HALT),
        ]
    assert [packet for _, packet in sent] == [
        frame(100, 5, Command.UP),
        *wave,
        frame(106, 1, Command.UP),
        frame(112, 4, Command.UP),
        frame(118, 3, Command.UP),
        *(frame(increment, 2, Command.HALT) for increment in range(119, 124)),
        frame(124, 2, Command.UP),
    ]
    store = entry.runtime_data.store
    assert store.current_increment(1) == 125
    for channel in (1, 2, 3, 4, 5):
        assert store.channel_gap(1, channel) <= 25

    # Each cover's own frames are 0.9 s apart in the wave of three (0.3 s per
    # frame on air), and 0.5 s or more when resyncing alone
    times: dict[int, list[float]] = {}
    for time, packet in sent:
        times.setdefault(int(packet[-9:-7], 16), []).append(time)
    for channel in (1, 3, 4):
        spacing = [b - a for a, b in zip(times[channel], times[channel][1:])]
        assert all(0.85 <= gap <= 1.0 for gap in spacing), (channel, spacing)
    spacing = [b - a for a, b in zip(times[2], times[2][1:])]
    assert all(0.49 <= gap <= 0.6 for gap in spacing), spacing
    # The first wave's covers have their command about 5 s after its first call
    assert times[3][-1] - times[1][0] < 5.3


async def test_pairing_ignores_idle_resync(
    hass: HomeAssistant, hass_storage: dict, mock_stick, fast_air
) -> None:
    """Pairing and unpairing are never preceded by a resync."""
    _reader, writer = mock_stick
    entry = await _setup_entry(hass, hass_storage, subentries=[IDLE_SUBENTRY])

    await entry.runtime_data.async_train(1, 2)
    await hass.services.async_call(
        DOMAIN, "unpair", {"entity_id": "cover.kitchen"}, blocking=True
    )

    sequence = [*TRAIN_SEQUENCES[DEFAULT_TRAIN_VARIANT], *REMOVE_SEQUENCE]
    assert await _sent_after_settling(writer, minimum_calls=len(sequence)) == [
        encode_packet("1737B", 100 + index, 2, command)
        for index, command in enumerate(sequence)
    ]


async def test_resync_delay_is_reported(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """The hub reports when a command goes on air, so stops can be timed."""
    entry = await _setup_entry(hass, hass_storage)
    hub = entry.runtime_data
    with patch("custom_components.becker_centronic.hub.randrange", return_value=7):
        assert await hub.async_move_up(1, 2, resync_after_idle=600) == pytest.approx(
            6 * 0.7
        )
        assert await hub.async_move_down(1, 2, resync_after_idle=600) == 0.0


async def test_partial_position_stop_waits_for_the_resync(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """A stop after a partial move is timed from when the move goes on air."""
    entry = await _setup_entry(hass, hass_storage, subentries=[IDLE_SUBENTRY])
    hub = entry.runtime_data
    with (
        patch.object(hub, "async_move_up", AsyncMock(return_value=4.0)),
        patch.object(hub, "async_move_down", AsyncMock(return_value=4.0)),
        patch(
            "custom_components.becker_centronic.cover.async_call_later"
        ) as call_later,
    ):
        await hass.services.async_call(
            "cover",
            "set_cover_position",
            {"entity_id": "cover.kitchen", "position": 50},
            blocking=True,
        )
    delays = [call.args[1] for call in call_later.call_args_list]
    # 20 s from open to closed, half way is 10 s, plus 4 s until on air
    assert 14.0 in delays


async def test_migration_drops_send_twice(
    hass: HomeAssistant, hass_storage: dict, mock_stick
) -> None:
    """Covers stored by 1.0.0-local.3 lose the removed setting on update."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        data=SOCKET_DATA,
        title="Stick",
        entry_id="test_stick",
        unique_id="pi.local:5000",
        version=1,
        minor_version=1,
        subentries_data=[
            ConfigSubentryData(
                data={**IDLE_SUBENTRY["data"], "send_twice": True},
                subentry_id="coversub1",
                subentry_type="cover",
                title="Kitchen",
                unique_id="1:2",
            )
        ],
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    assert entry.minor_version == 2
    assert entry.subentries["coversub1"].data == IDLE_SUBENTRY["data"]
    assert hass.states.get("cover.kitchen") is not None
