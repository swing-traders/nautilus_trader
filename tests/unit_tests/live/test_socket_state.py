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

import pytest

from nautilus_trader.common import SocketState
from nautilus_trader.common import SocketStateChanged
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.component import TestClock
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import TraderId


@pytest.mark.parametrize(
    ("client_id", "endpoint", "topic"),
    [
        ("BINANCE", "market", "events.system.SocketStateChanged.BINANCE.market"),
        (
            "CLIENT.A*?",
            "public.market~",
            "events.system.SocketStateChanged.CLIENT%2EA%2A%3F.public%2Emarket%7E",
        ),
    ],
)
def test_socket_event_uses_upstream_fields_and_literal_topic_components(client_id, endpoint, topic):
    clock = TestClock()
    clock.set_time(123)
    msgbus = MessageBus(trader_id=TraderId("TEST-001"), clock=clock)
    client = SimpleNamespace(
        id=ClientId(client_id),
        venue=None,
        _msgbus=msgbus,
        _clock=clock,
    )
    events = []
    unrelated = []
    msgbus.subscribe(topic, events.append)
    msgbus.subscribe("events.system.SocketStateChanged.OTHER.*", unrelated.append)

    LiveMarketDataClient._handle_socket_state(client, endpoint, SocketState.CONNECTED)

    assert len(events) == 1
    event = events[0]
    assert isinstance(event, SocketStateChanged)
    assert str(event.trader_id) == "TEST-001"
    assert str(event.client_id) == client_id
    assert event.venue is None
    assert event.endpoint == endpoint
    assert event.state == SocketState.CONNECTED
    assert event.ts_event == event.ts_init == 123
    assert unrelated == []
    with pytest.raises(AttributeError):
        event.endpoint = "changed"
