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

from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pandas as pd
import pytest

from nautilus_trader.adapters.bybit.config import BybitDataClientConfig
from nautilus_trader.adapters.bybit.constants import BYBIT_VENUE
from nautilus_trader.adapters.bybit.data import BybitDataClient
from nautilus_trader.common import SocketState
from nautilus_trader.common import SocketStateChanged
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.model.data import BarType
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol
from tests.integration_tests.adapters.bybit.conftest import _create_ws_mock


@pytest.fixture
def data_client_builder(
    event_loop,
    mock_http_client,
    msgbus,
    cache,
    live_clock,
    mock_instrument_provider,
):
    def builder(monkeypatch, *, config_kwargs: dict | None = None):
        ws_client = _create_ws_mock()
        ws_iter = iter([ws_client])

        monkeypatch.setattr(
            "nautilus_trader.adapters.bybit.data.nautilus_pyo3.BybitWebSocketClient.new_public",
            lambda *args, **kwargs: next(ws_iter),
        )

        mock_http_client.reset_mock()
        mock_http_client.request_instruments.return_value = []
        mock_instrument_provider.initialize.reset_mock()
        mock_instrument_provider.instruments_pyo3.reset_mock()
        mock_instrument_provider.instruments_pyo3.return_value = [
            MagicMock(name="py_instrument"),
        ]

        config = BybitDataClientConfig(
            api_key="test_api_key",
            api_secret="test_api_secret",
            product_types=(nautilus_pyo3.BybitProductType.SPOT,),
            **(config_kwargs or {}),
        )

        client = BybitDataClient(
            loop=event_loop,
            client=mock_http_client,
            msgbus=msgbus,
            cache=cache,
            clock=live_clock,
            instrument_provider=mock_instrument_provider,
            config=config,
            name=None,
        )

        return client, ws_client, mock_http_client, mock_instrument_provider

    return builder


@pytest.mark.asyncio
async def test_connect_and_disconnect_manage_resources(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    # Act
    await client._connect()

    try:
        # Assert
        instrument_provider.initialize.assert_awaited_once()
        http_client.cache_instrument.assert_called_once_with(
            instrument_provider.instruments_pyo3.return_value[0],
        )
        ws_client.connect.assert_awaited_once()
        assert ws_client.wait_until_active.await_count >= 1
    finally:
        await client._disconnect()

    # Assert
    ws_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_subscribe_order_book_deltas(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        ws_client.subscribe_orderbook.reset_mock()

        command = SimpleNamespace(
            book_type=BookType.L2_MBP,
            depth=50,
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )

        # Act
        await client._subscribe_order_book_deltas(command)

        # Assert
        expected_id = nautilus_pyo3.InstrumentId.from_str("BTCUSDT-SPOT.BYBIT")
        ws_client.subscribe_orderbook.assert_awaited_once_with(expected_id, 50)
    finally:
        await client._disconnect()


@pytest.mark.asyncio
async def test_subscribe_quote_ticks(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        ws_client.subscribe_orderbook.reset_mock()

        command = SimpleNamespace(
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )

        # Act
        await client._subscribe_quote_ticks(command)

        # Assert: SPOT instruments use orderbook depth=1 for quotes
        expected_id = nautilus_pyo3.InstrumentId.from_str("BTCUSDT-SPOT.BYBIT")
        ws_client.subscribe_orderbook.assert_awaited_once_with(expected_id, 1)
    finally:
        await client._disconnect()


@pytest.mark.asyncio
async def test_subscribe_trade_ticks(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        ws_client.subscribe_trades.reset_mock()

        command = SimpleNamespace(
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )

        # Act
        await client._subscribe_trade_ticks(command)

        # Assert
        expected_id = nautilus_pyo3.InstrumentId.from_str("BTCUSDT-SPOT.BYBIT")
        ws_client.subscribe_trades.assert_awaited_once_with(expected_id)
    finally:
        await client._disconnect()


@pytest.mark.asyncio
async def test_subscribe_bars(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        ws_client.subscribe_bars.reset_mock()

        bar_type = BarType.from_str("BTCUSDT-SPOT.BYBIT-1-MINUTE-LAST-EXTERNAL")
        command = SimpleNamespace(bar_type=bar_type)

        # Act
        await client._subscribe_bars(command)

        # Assert
        expected_bar_type = nautilus_pyo3.BarType.from_str(
            "BTCUSDT-SPOT.BYBIT-1-MINUTE-LAST-EXTERNAL",
        )
        ws_client.subscribe_bars.assert_awaited_once_with(expected_bar_type)
    finally:
        await client._disconnect()


@pytest.mark.asyncio
async def test_subscribe_funding_rates(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        ws_client.subscribe_ticker.reset_mock()

        # SPOT instruments don't support funding rates
        command = SimpleNamespace(
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )

        # Act
        await client._subscribe_funding_rates(command)

        # Assert: SPOT should not subscribe (returns early with warning)
        ws_client.subscribe_ticker.assert_not_awaited()
    finally:
        await client._disconnect()


@pytest.mark.asyncio
async def test_unsubscribe_order_book_deltas(data_client_builder, monkeypatch):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )

    await client._connect()
    try:
        # First subscribe to track the depth
        subscribe_command = SimpleNamespace(
            book_type=BookType.L2_MBP,
            depth=50,
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )
        await client._subscribe_order_book_deltas(subscribe_command)

        ws_client.unsubscribe_orderbook.reset_mock()

        # Now unsubscribe
        unsubscribe_command = SimpleNamespace(
            instrument_id=InstrumentId(Symbol("BTCUSDT-SPOT"), BYBIT_VENUE),
        )

        # Act
        await client._unsubscribe_order_book_deltas(unsubscribe_command)

        # Assert
        expected_id = nautilus_pyo3.InstrumentId.from_str("BTCUSDT-SPOT.BYBIT")
        ws_client.unsubscribe_orderbook.assert_awaited_once_with(expected_id, 50)
    finally:
        await client._disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, 300])
async def test_request_bars_passes_limit_through(data_client_builder, monkeypatch, limit):
    # Arrange
    client, ws_client, http_client, instrument_provider = data_client_builder(
        monkeypatch,
    )
    http_client.request_bars = AsyncMock(return_value=[])

    request = RequestBars(
        bar_type=BarType.from_str("BTCUSDT-LINEAR.BYBIT-5-MINUTE-LAST-EXTERNAL"),
        start=pd.Timestamp("2024-01-01", tz="UTC"),
        end=pd.Timestamp("2024-01-17", tz="UTC"),
        limit=limit,
        client_id=ClientId("BYBIT"),
        venue=BYBIT_VENUE,
        callback=None,
        request_id=UUID4(),
        ts_init=0,
        params=None,
    )

    # Act
    await client._request_bars(request)

    # Assert
    http_client.request_bars.assert_awaited_once()
    assert http_client.request_bars.call_args.kwargs["limit"] == limit


@pytest.mark.asyncio
async def test_reconnect_publishes_one_socket_event_per_callback(
    data_client_builder,
    monkeypatch,
    msgbus,
):
    client, ws_client, _, _ = data_client_builder(monkeypatch)
    events = []
    msgbus.subscribe("events.system.SocketStateChanged.*", events.append)

    await client._connect()
    try:
        # Initial connection and ordinary messages are not reconnect notifications.
        assert events == []
        callback = ws_client.connect.call_args.kwargs["callback"]
        callback(b"ordinary message")
        assert events == []

        callback(SocketState.CONNECTED)
        assert len(events) == 1
        event = events[0]
        assert isinstance(event, SocketStateChanged)
        assert str(event.trader_id) == str(msgbus.trader_id)
        assert str(event.client_id) == str(client.id)
        assert str(event.venue) == str(BYBIT_VENUE)
        assert event.endpoint == "bybit-spot-market-streams"
        assert event.state == SocketState.CONNECTED
        assert event.ts_event == event.ts_init
        assert event.ts_event > 0

        callback(SocketState.CONNECTED)
        assert len(events) == 2
        assert events[1].event_id != event.event_id
    finally:
        await client._disconnect()

    assert len(events) == 2
