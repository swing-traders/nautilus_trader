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


import msgspec

from nautilus_trader.cache.adapter import CachePostgresAdapter
from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.config import CacheConfig
from nautilus_trader.cache.database import CacheDatabaseAdapter
from nautilus_trader.cache.facade import CacheDatabaseFacade
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.serialization.serializer import MsgSpecSerializer


__all__ = ["create_cache"]


def _create_cache_database(
    *, config: CacheConfig, trader_id: TraderId, instance_id: UUID4
) -> CacheDatabaseFacade | None:
    if config.database is None:
        return None
    if config.database.type == "redis":
        if config.database.database is not None:
            raise ValueError("Redis database names are not supported")
        encoding = config.encoding.lower()
        return CacheDatabaseAdapter(
            trader_id=trader_id,
            instance_id=instance_id,
            serializer=MsgSpecSerializer(
                encoding=msgspec.msgpack if encoding == "msgpack" else msgspec.json,
                timestamps_as_str=True,
                timestamps_as_iso8601=config.timestamps_as_iso8601,
            ),
            config=config,
        )
    elif config.database.type == "postgres":
        if config.use_instance_id:
            raise ValueError("PostgreSQL general documents do not support use_instance_id")
        return CachePostgresAdapter(trader_id=trader_id, config=config)
    else:
        raise ValueError(f"Unrecognized cache database type: {config.database.type!r}")


def create_cache(
    *, config: CacheConfig, trader_id: TraderId, instance_id: UUID4 | None = None
) -> Cache:
    """Construct a cache without loading or flushing; the caller owns disposal."""
    if config.flush_on_start:
        raise ValueError("standalone cache construction refuses flush_on_start=True")
    if config.use_instance_id and instance_id is None:
        raise ValueError("instance_id is required when use_instance_id=True")
    database = _create_cache_database(
        config=config,
        trader_id=trader_id,
        instance_id=instance_id if instance_id is not None else UUID4(),
    )
    try:
        return Cache(database=database, config=config)
    except BaseException:
        if database is not None:
            database.close()
        raise
