# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pandas as pd
import pytest
from aiohttp import web

from nautilus_trader.adapters.binance import data as binance_data
from nautilus_trader.adapters.binance.common.enums import BinanceAccountType
from nautilus_trader.adapters.binance.common.enums import BinanceErrorCode
from nautilus_trader.adapters.binance.config import BinanceDataClientConfig
from nautilus_trader.adapters.binance.factories import BinanceLiveDataClientFactory
from nautilus_trader.adapters.binance.http.error import BinanceClientError
from nautilus_trader.adapters.binance.http.error import BinanceServerError
from nautilus_trader.adapters.binance.websocket import client as binance_websocket
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common import SocketState
from nautilus_trader.common import SocketStateChanged
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.test_kit.mocks.cache_database import MockCacheDatabase
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs
from tests.integration_tests.adapters.websocket_server import local_websocket_server


@pytest.fixture
def data_account_type():
    return BinanceAccountType.USDT_FUTURES


@pytest.fixture
def refresh_client(event_loop, monkeypatch, data_account_type):
    clock = LiveClock()
    client = BinanceLiveDataClientFactory.create(
        loop=event_loop,
        name="BINANCE",
        config=BinanceDataClientConfig(
            api_key="SOME_BINANCE_API_KEY",
            api_secret="SOME_BINANCE_API_SECRET",
            account_type=data_account_type,
        ),
        msgbus=MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock),
        cache=Cache(database=MockCacheDatabase()),
        clock=clock,
    )
    log = MagicMock()
    monkeypatch.setattr(type(client), "_log", property(lambda _self: log))

    async def no_sleep(_seconds):
        return None

    monkeypatch.setattr(binance_data.asyncio, "sleep", no_sleep)
    client._send_all_instruments_to_data_engine = MagicMock()
    return client, log


def _reloads(client, *outcomes):
    initialize = AsyncMock(side_effect=list(outcomes))
    client._instrument_provider = MagicMock(initialize=initialize)
    return initialize


@pytest.mark.asyncio
async def test_refresh_retryable_code_warns_with_count_and_success_logs_no_error(refresh_client):
    # Arrange
    client, log = refresh_client
    retryable = BinanceServerError(
        500,
        {"code": BinanceErrorCode.DISCONNECTED.value, "msg": "Disconnected"},
        {},
    )
    _reloads(client, retryable, None, asyncio.CancelledError())

    # Act
    await client._update_instruments(1)

    # Assert
    warnings = [call.args[0] for call in log.warning.call_args_list]
    assert len(warnings) == 1
    assert "1/3" in warnings[0]
    log.error.assert_not_called()
    client._send_all_instruments_to_data_engine.assert_called_once()


@pytest.mark.parametrize(
    "error",
    [
        BinanceClientError(400, {"code": -99999, "msg": "Unknown"}, {}),
        RuntimeError("connection reset"),
    ],
    ids=["unknown-binance-code", "non-binance-exception"],
)
@pytest.mark.asyncio
async def test_refresh_unclassified_error_logs_one_error_and_runs_next_interval(
    refresh_client,
    error,
):
    # Arrange
    client, log = refresh_client
    initialize = _reloads(client, error, asyncio.CancelledError())

    # Act
    await client._update_instruments(1)

    # Assert
    assert log.error.call_count == 1
    log.warning.assert_not_called()
    assert initialize.await_count == 2


@pytest.mark.asyncio
async def test_refresh_cancelled_returns(refresh_client):
    # Arrange
    client, log = refresh_client
    initialize = _reloads(client, asyncio.CancelledError())

    # Act
    await client._update_instruments(1)

    # Assert
    assert initialize.await_count == 1
    log.error.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("data_account_type", "websocket", "endpoint"),
    [
        (BinanceAccountType.SPOT, "_ws_client", "binance-spot-market-streams"),
        (BinanceAccountType.SPOT, "_ws_public_client", "binance-spot-public-streams"),
        (BinanceAccountType.USDT_FUTURES, "_ws_client", "binance-futures-market-streams"),
        (BinanceAccountType.USDT_FUTURES, "_ws_public_client", "binance-futures-public-streams"),
    ],
)
async def test_reconnect_publishes_before_recovering_books(refresh_client, websocket, endpoint):
    client, _ = refresh_client
    events = []
    client._msgbus.subscribe(
        f"events.system.SocketStateChanged.BINANCE.{endpoint}",
        events.append,
    )
    bar_type = BarType.from_str("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL")
    client._book_depths[bar_type.instrument_id] = 5

    async def recover(_instrument_id):
        assert len(events) == 1

    client._order_book_snapshot_then_deltas = AsyncMock(side_effect=recover)
    callback = getattr(client, websocket)._handler_reconnect

    # Constructing the client does not report a reconnect.
    assert events == []
    recovery = callback()
    assert len(events) == 1
    await recovery
    event = events[0]
    assert isinstance(event, SocketStateChanged)
    assert str(event.trader_id) == str(client._msgbus.trader_id)
    assert str(event.client_id) == "BINANCE"
    assert str(event.venue) == "BINANCE"
    assert event.endpoint == endpoint
    assert event.state == SocketState.CONNECTED
    assert event.ts_event == event.ts_init
    assert event.ts_event > 0
    client._order_book_snapshot_then_deltas.assert_awaited_once()

    client._book_depths.clear()
    await callback()
    assert len(events) == 2
    assert events[1].event_id != event.event_id


@pytest.mark.asyncio
async def test_native_reconnect_runs_on_loop_before_next_message(refresh_client, monkeypatch):
    client, _ = refresh_client
    websocket = client._ws_client
    native_connect = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr(
        binance_websocket,
        "WebSocketClient",
        SimpleNamespace(connect=native_connect),
    )
    websocket._resubscribe_client = AsyncMock()
    events = []
    client._msgbus.subscribe(
        "events.system.SocketStateChanged.BINANCE.*",
        lambda event: events.append((event, threading.get_ident())),
    )
    await websocket._connect_client(0, ["btcusdt@kline_1m"])
    assert events == []
    reconnect = native_connect.call_args.kwargs["post_reconnection"]
    resumed_message = asyncio.get_running_loop().create_future()

    def reconnect_from_native_thread():
        reconnect()
        client._loop.call_soon_threadsafe(lambda: resumed_message.set_result(len(events)))

    await asyncio.to_thread(reconnect_from_native_thread)
    assert await resumed_message == 1
    await asyncio.gather(*websocket._tasks)

    assert len(events) == 1
    assert events[0][1] == threading.get_ident()
    websocket._resubscribe_client.assert_awaited_once()


@pytest.mark.asyncio
async def test_immediate_reconnect_frame_follows_socket_event():
    clock = LiveClock()
    client = BinanceLiveDataClientFactory.create(
        loop=asyncio.get_running_loop(),
        name="BINANCE",
        config=BinanceDataClientConfig(
            api_key="test-key",
            api_secret="test-secret",
            account_type=BinanceAccountType.USDT_FUTURES,
        ),
        msgbus=MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock),
        cache=Cache(database=MockCacheDatabase()),
        clock=clock,
    )
    connections = asyncio.Queue()
    messages = asyncio.Queue()
    observed = []
    closed_bar = '{"stream":"btcusdt@kline_1m","data":{"e":"kline","k":{"x":true}}}'
    connection_count = 0

    async def serve(request):
        nonlocal connection_count
        connection_count += 1
        websocket = web.WebSocketResponse()
        await websocket.prepare(request)
        connections.put_nowait(websocket)
        await websocket.send_str("initial" if connection_count == 1 else closed_bar)
        async for _ in websocket:
            pass
        return websocket

    def receive(raw):
        observed.append(("message", raw))
        messages.put_nowait(raw)

    websocket = client._ws_client
    websocket._handler = receive
    client._msgbus.subscribe(
        "events.system.SocketStateChanged.BINANCE.*",
        lambda event: observed.append(("reconnect", event.endpoint)),
    )
    async with local_websocket_server(serve) as url:
        websocket._base_url = url
        try:
            await websocket._connect_client(0, ["btcusdt@kline_1m"])
            assert await asyncio.wait_for(messages.get(), timeout=10) == b"initial"
            assert observed == [("message", b"initial")]
            first = await asyncio.wait_for(connections.get(), timeout=10)
            await first.close()
            assert await asyncio.wait_for(messages.get(), timeout=10) == closed_bar.encode()
            assert observed == [
                ("message", b"initial"),
                ("reconnect", "binance-futures-market-streams"),
                ("message", closed_bar.encode()),
            ]
        finally:
            await websocket.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("contents", ["empty", "incomplete", "complete", "mixed"])
async def test_bar_history_completes_even_without_complete_bars(refresh_client, contents):
    client, _ = refresh_client
    now = client._clock.timestamp_ns()
    complete = SimpleNamespace(ts_event=now - 60_000_000_000)
    incomplete = SimpleNamespace(ts_event=now + 60_000_000_000)
    bars = {
        "empty": [],
        "incomplete": [incomplete],
        "complete": [complete],
        "mixed": [complete, incomplete],
    }[contents]
    client._http_market.request_binance_bars = AsyncMock(return_value=bars)
    responses = []
    client._msgbus.register("DataEngine.response", responses.append)
    request = RequestBars(
        bar_type=BarType.from_str("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
        start=pd.Timestamp("2026-01-01", tz="UTC"),
        end=pd.Timestamp("2026-01-02", tz="UTC"),
        limit=0,
        client_id=ClientId("BINANCE"),
        venue=Venue("BINANCE"),
        callback=None,
        request_id=UUID4(),
        ts_init=0,
        params={"subscription_name": "outage-check"},
    )

    await client._request_bars(request)

    client._http_market.request_binance_bars.assert_awaited_once()
    expected = [complete] if contents in ("complete", "mixed") else []
    assert len(responses) == 1
    response = responses[0]
    assert response.data == expected
    assert response.correlation_id == request.id
    assert response.client_id == request.client_id
    assert response.venue == request.venue
    assert response.start == request.start
    assert response.end == request.end
    assert response.params == request.params


@pytest.mark.asyncio
async def test_failed_bar_history_is_not_reported_as_empty_success(refresh_client):
    client, _ = refresh_client
    client._http_market.request_binance_bars = AsyncMock(side_effect=RuntimeError("offline"))
    responses = []
    client._msgbus.register("DataEngine.response", responses.append)
    request = SimpleNamespace(
        bar_type=BarType.from_str("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
        start=pd.Timestamp("2026-01-01", tz="UTC"),
        end=pd.Timestamp("2026-01-02", tz="UTC"),
        limit=0,
    )

    with pytest.raises(RuntimeError, match="offline"):
        await client._request_bars(request)

    assert responses == []
