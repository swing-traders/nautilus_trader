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

from typing import Any

import pandas as pd

from nautilus_trader.accounting.accounts.base import Account
from nautilus_trader.cache.facade import CacheDatabaseFacade
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import PositionId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.instruments import SyntheticInstrument
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order
from nautilus_trader.model.position import Position
from nautilus_trader.trading.strategy import Strategy


class MockCacheDatabase(CacheDatabaseFacade):
    """
    Provides a mock cache database for testing.
    """

    def __init__(
        self,
        trader_id: TraderId = TraderId("TESTER-000"),
        general_by_trader: dict[TraderId, dict[str, bytes]] | None = None,
        collections_by_trader: dict[TraderId, dict[str, dict]] | None = None,
    ) -> None:
        super().__init__(trader_id=trader_id)
        self._general_by_trader = {} if general_by_trader is None else general_by_trader
        self.general = self._general_by_trader.setdefault(trader_id, {})
        self._collections_by_trader = {} if collections_by_trader is None else collections_by_trader
        owned_collections = self._collections_by_trader.setdefault(trader_id, {})
        self.currencies: dict[str, Currency] = owned_collections.setdefault("currencies", {})
        self.instruments: dict[InstrumentId, Instrument] = owned_collections.setdefault(
            "instruments", {}
        )
        self.synthetics: dict[InstrumentId, SyntheticInstrument] = owned_collections.setdefault(
            "synthetics", {}
        )
        self.accounts: dict[AccountId, Account] = owned_collections.setdefault("accounts", {})
        self.orders: dict[ClientOrderId, Order] = owned_collections.setdefault("orders", {})
        self.positions: dict[PositionId, Position] = owned_collections.setdefault("positions", {})
        self.order_states: dict[ClientOrderId, dict[str, Any]] = owned_collections.setdefault(
            "order_states", {}
        )
        self.position_states: dict[PositionId, dict[str, Any]] = owned_collections.setdefault(
            "position_states", {}
        )
        self._health = owned_collections.setdefault("health", {})
        self._index_order_position: dict[ClientOrderId, PositionId] = owned_collections.setdefault(
            "_index_order_position", {}
        )
        self._index_order_client: dict[ClientOrderId, ClientId] = owned_collections.setdefault(
            "_index_order_client", {}
        )

    @property
    def last_heartbeat(self) -> int:
        return self._health.get("heartbeat", 0)

    @last_heartbeat.setter
    def last_heartbeat(self, value: int) -> None:
        self._health["heartbeat"] = value

    def keys_general_all(self, prefix: str = "") -> list[tuple[TraderId, str]]:
        if not isinstance(prefix, str):
            raise TypeError("general prefix must be a string")
        return sorted(
            [
                (owner, key)
                for owner, values in self._general_by_trader.items()
                for key in values
                if key.startswith(prefix)
            ],
            key=lambda address: (str(address[0]), address[1]),
        )

    def load_general_for(self, trader_id: TraderId, key: str) -> bytes | None:
        if not isinstance(trader_id, TraderId):
            raise TypeError("trader_id must be a TraderId")

        if not isinstance(key, str):
            raise TypeError("general key must be a string")
        return self._general_by_trader.get(trader_id, {}).get(key)

    def delete_general_for(self, trader_id: TraderId, key: str) -> int:
        if not isinstance(trader_id, TraderId):
            raise TypeError("trader_id must be a TraderId")

        if not isinstance(key, str):
            raise TypeError("general key must be a string")
        values = self._general_by_trader.get(trader_id, {})
        deleted = int(key in values)
        values.pop(key, None)
        return deleted

    def flush_trader(self, trader_id: TraderId) -> int:
        if not isinstance(trader_id, TraderId):
            raise TypeError("trader_id must be a TraderId")
        general = self._general_by_trader.get(trader_id, {})
        removed = len(general)
        general.clear()
        for values in self._collections_by_trader.get(trader_id, {}).values():
            removed += len(values)
            values.clear()
        return removed

    def traders(self) -> list[TraderId]:
        owners = {owner for owner, values in self._general_by_trader.items() if values}
        owners.update(
            owner
            for owner, collections in self._collections_by_trader.items()
            if any(collections.values())
        )
        return sorted(owners, key=str)

    def close(self) -> None:
        pass

    def add(self, key: str, value: bytes) -> None:
        if not isinstance(key, str):
            raise TypeError("general key must be a string")

        if not isinstance(value, bytes):
            raise TypeError("general value must be bytes")
        self.general[key] = value

    def load_general(self, key: str) -> bytes | None:
        if not isinstance(key, str):
            raise TypeError("general key must be a string")
        return self.general.get(key)

    def delete_general(self, key: str) -> int:
        if not isinstance(key, str):
            raise TypeError("general key must be a string")
        deleted = int(key in self.general)
        self.general.pop(key, None)
        return deleted

    def keys_general(self, prefix: str = "") -> list[str]:
        if not isinstance(prefix, str):
            raise TypeError("general prefix must be a string")
        return sorted(key for key in self.general if key.startswith(prefix))

    def flush(self) -> None:
        self.general.clear()
        self.currencies.clear()
        self.instruments.clear()
        self.synthetics.clear()
        self.accounts.clear()
        self.orders.clear()
        self.positions.clear()
        self.order_states.clear()
        self.position_states.clear()
        self._health.clear()
        self._index_order_position.clear()
        self._index_order_client.clear()

    def load_all(self) -> dict:
        return {
            "currencies": self.currencies.copy(),
            "instruments": self.instruments.copy(),
            "synthetics": self.synthetics.copy(),
            "accounts": self.accounts.copy(),
            "orders": self.orders.copy(),
            "positions": self.positions.copy(),
        }

    def load(self) -> dict:
        return self.general.copy()

    def load_currencies(self) -> dict:
        return self.currencies.copy()

    def load_instruments(self) -> dict:
        return self.instruments.copy()

    def load_synthetics(self) -> dict:
        return self.synthetics.copy()

    def load_accounts(self) -> dict:
        return self.accounts.copy()

    def load_orders(self) -> dict:
        return self.orders.copy()

    def load_positions(self) -> dict:
        return self.positions.copy()

    def load_currency(self, code: str) -> Currency:
        return self.currencies.get(code)

    def load_instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        return self.instruments.get(instrument_id)

    def load_synthetic(self, instrument_id: InstrumentId) -> SyntheticInstrument | None:
        return self.synthetics.get(instrument_id)

    def load_account(self, account_id: AccountId) -> Account | None:
        return self.accounts.get(account_id)

    def load_order(self, client_order_id: ClientOrderId) -> Order | None:
        return self.orders.get(client_order_id)

    def load_index_order_position(self) -> dict[ClientOrderId, PositionId]:
        return self._index_order_position

    def load_index_order_client(self) -> dict[ClientOrderId, ClientId]:
        return self._index_order_client

    def load_position(self, position_id: PositionId) -> Position | None:
        return self.positions.get(position_id)

    def load_strategy(self, strategy_id: StrategyId) -> dict:
        return {}

    def delete_strategy(self, strategy_id: StrategyId) -> None:
        pass

    def add_currency(self, currency: Currency) -> None:
        self.currencies[currency.code] = currency

    def add_instrument(self, instrument: Instrument) -> None:
        self.instruments[instrument.id] = instrument

    def add_synthetic(self, synthetic: SyntheticInstrument) -> None:
        self.synthetics[synthetic.id] = synthetic

    def add_account(self, account: Account) -> None:
        self.accounts[account.id] = account

    def add_order(
        self,
        order: Order,
        position_id: PositionId | None = None,
        client_id: ClientId | None = None,
    ) -> None:
        self.orders[order.client_order_id] = order
        self._index_order_position[order.client_order_id] = position_id
        self._index_order_client[order.client_order_id] = client_id

    def add_position(self, position: Position) -> None:
        self.positions[position.id] = position

    def index_order_position(self, client_order_id: ClientOrderId, position_id: PositionId) -> None:
        self._index_order_position[client_order_id] = position_id

    def update_account(self, event: Account) -> None:
        pass  # Would persist the event

    def update_order(self, order: Order) -> None:
        pass  # Would persist the event

    def update_position(self, position: Position) -> None:
        pass  # Would persist the event

    def update_strategy(self, strategy: Strategy) -> None:
        pass  # Would persist the user state dict

    def snapshot_order_state(self, order: Order) -> None:
        self.order_states[order.client_order_id] = order.to_dict()

    def snapshot_position_state(
        self,
        position: Position,
        ts_snapshot: int,
        unrealized_pnl: Money | None = None,
    ) -> None:
        position_state = position.to_dict()

        if unrealized_pnl is not None:
            position_state["unrealized_pnl"] = str(unrealized_pnl)

        position_state["ts_snapshot"] = ts_snapshot

        self.order_states[position.id] = position_state

    def heartbeat(self, timestamp: pd.Timestamp) -> None:
        self.last_heartbeat = timestamp.value
