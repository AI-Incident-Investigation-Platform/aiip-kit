import asyncio
from collections.abc import Mapping
from typing import Protocol

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractExchange, AbstractRobustConnection
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.amqp import amqp_message
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination

LIVE_REVISION = "x-aiip-live-revision"
PROJECT_REVISION = "x-aiip-project-revision"
_ADVANCE = """
local revisions = {}
for i,key in ipairs(KEYS) do
    revisions[i] = redis.call('INCR', key)
    redis.call('EXPIRE', key, 7200)
end
return revisions
"""


def revision_key(route: str) -> str:
    return f"realtime:revision:{route}"


class Publisher(Protocol):
    async def publish(
        self,
        destination: Destination,
        body: bytes,
        message: MessageV1,
        headers: Mapping[str, str],
    ) -> None:
        """Публикует и ждёт подтверждения брокера.

        Raises:
            DependencyUnavailableError: брокер недоступен, не подтвердил или вернул сообщение.
        """
        ...


class AmqpPublisher:
    """Публикация с publisher confirm. Соединение — при первой публикации, дальше само.

    Exchange объявляется идемпотентно тем же типом и durable: его владелец и
    получатели объявляют его так же.
    """

    def __init__(
        self,
        url: str,
        *,
        connect_timeout: float = 5,
        publish_timeout: float = 5,
        revisions: Redis | None = None,
    ) -> None:
        self._revisions = revisions
        self._url = url
        self._connect_timeout = connect_timeout
        self._publish_timeout = publish_timeout
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchanges: dict[str, AbstractExchange] = {}
        self._connecting = asyncio.Lock()

    async def publish(
        self,
        destination: Destination,
        body: bytes,
        message: MessageV1,
        headers: Mapping[str, str],
    ) -> None:
        try:
            # Внутренний timeout basic_publish не ограничивает ожидание reconnect.
            async with asyncio.timeout(self._connect_timeout):
                exchange = await self._exchange(destination)
            async with asyncio.timeout(self._publish_timeout):
                if self._revisions is not None and destination.exchange.endswith(".live"):
                    # После commit, до публикации: потеря даже последнего кадра видна при renew.
                    route = destination.routing_key
                    keys = [revision_key(route)]
                    if route.startswith("project.") and ".investigation." in route:
                        keys.append(revision_key(route.partition(".investigation.")[0]))
                    try:
                        revisions = await self._revisions.eval(_ADVANCE, len(keys), *keys)
                    except RedisError as exc:
                        raise DependencyUnavailableError("dragonfly") from exc
                    headers = {**headers, LIVE_REVISION: str(revisions[0])}
                    if len(keys) == 2:
                        headers = {**headers, PROJECT_REVISION: str(revisions[1])}
                await exchange.publish(
                    amqp_message(body, message, headers),
                    routing_key=destination.routing_key,
                    mandatory=destination.mandatory,
                    timeout=self._publish_timeout,
                )
        except (ChannelInvalidStateError, AMQPError, OSError) as exc:
            raise DependencyUnavailableError("rabbitmq") from exc

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()

    async def _exchange(self, destination: Destination) -> AbstractExchange:
        async with self._connecting:
            if self._connection is None or self._connection.is_closed:
                self._connection = await aio_pika.connect_robust(
                    self._url, timeout=self._connect_timeout
                )
                self._channel = None
            # RobustChannel восстанавливает exchange сам при временном разрыве.
            # После окончательного закрытия объекты старого канала непригодны.
            await self._connection.ready()
            if self._channel is None or self._channel.is_closed:
                self._exchanges.clear()
                self._channel = await self._connection.channel(
                    publisher_confirms=True, on_return_raises=True
                )
            if destination.exchange not in self._exchanges:
                self._exchanges[destination.exchange] = await self._channel.declare_exchange(
                    destination.exchange,
                    aio_pika.ExchangeType(destination.exchange_type),
                    durable=True,
                )
            return self._exchanges[destination.exchange]


class FakePublisher:
    """Публикатор для тестов: запоминает отправленное, может падать по заказу."""

    def __init__(self) -> None:
        self.published: list[tuple[Destination, MessageV1, dict[str, str]]] = []
        self.fail_next = 0

    async def publish(
        self,
        destination: Destination,
        body: bytes,
        message: MessageV1,
        headers: Mapping[str, str],
    ) -> None:
        if self.fail_next > 0:
            self.fail_next -= 1
            raise DependencyUnavailableError("rabbitmq")
        self.published.append((destination, message, dict(headers)))
