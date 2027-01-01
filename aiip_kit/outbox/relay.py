import asyncio
import json
import logging
import random
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import Table, delete, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from aiip_kit.errors import DependencyUnavailableError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.publisher import Publisher
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.schedule import listen, run_scheduled
from aiip_kit.outbox.tables import NOTIFY_CHANNEL

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RelaySettings:
    batch_size: int = 50
    lease_seconds: int = 30
    max_attempts: int = 60
    max_backoff_seconds: int = 300
    # отправленные строки хранятся сутки для разбора, потом удаляются
    keep_delivered_hours: int = 24
    purge_every_seconds: int = 60
    independent_exchange: str | None = None


@dataclass(frozen=True)
class _Claimed:
    message_id: UUID
    destination: dict[str, Any]
    body: dict[str, Any]
    headers: dict[str, str]
    attempts: int
    available_at: datetime


class OutboxRelay:
    """Отправляет outbox в брокер. Живёт в процессе сервиса, реплик сколько угодно.

    Короткая транзакция захватывает строки `FOR UPDATE SKIP LOCKED` и ставит
    lease → commit → публикация с confirm без открытой транзакции → отметка
    только при совпадении `lease_token`. Повтор после падения публикует то же
    сообщение с тем же `message_id`: получатель отсекает его inbox'ом.
    """

    def __init__(
        self,
        session_maker: async_sessionmaker[AsyncSession],
        table: Table,
        publisher: Publisher,
        settings: RelaySettings | None = None,
    ) -> None:
        self._session_maker = session_maker
        self._table = table
        self._publisher = publisher
        self._settings = settings or RelaySettings()
        self._wake = asyncio.Event()

    def wake(self) -> None:
        self._wake.set()

    async def run(
        self,
        stop: asyncio.Event,
        listen_dsn: str,
        *,
        channels: Mapping[str, asyncio.Event] | None = None,
    ) -> None:
        subscriptions = {**(channels or {}), NOTIFY_CHANNEL: self._wake}
        async with asyncio.TaskGroup() as group:
            listener = group.create_task(listen(listen_dsn, subscriptions))
            try:
                await run_scheduled(
                    stop,
                    self._wake,
                    self._drain,
                    self.purge_delivered,
                    self._settings.purge_every_seconds,
                )
            finally:
                listener.cancel()

    async def _drain(self) -> float | None:
        if await self.run_once() >= self._settings.batch_size:
            return 0
        c = self._table.c
        # Учитываем и чужие lease: после падения владельца нового NOTIFY не будет.
        deadline = func.min(func.greatest(c.available_at, c.lease_until))
        async with self._session_maker() as session:
            delay = await session.scalar(
                select(deadline - func.now()).where(c.delivered_at.is_(None), c.parked_at.is_(None))
            )
        return None if delay is None else max(0.05, delay.total_seconds())

    async def run_once(self) -> int:
        """Один проход: захватить, отправить, отметить. Возвращает число захваченных."""
        lease_token = uuid.uuid4()
        deadline = asyncio.get_running_loop().time() + self._settings.lease_seconds / 2
        claimed = await self._claim(lease_token)
        independent = self._settings.independent_exchange
        if independent is not None and len(claimed) > 1:
            # UPDATE RETURNING не гарантирует порядок исходного SELECT.
            claimed.sort(key=lambda item: (item.available_at, item.message_id))
            separate: list[_Claimed] = []
            regular: list[_Claimed] = []
            for item in claimed:
                isolated = (
                    isinstance(item.destination, dict)
                    and item.destination.get("exchange") == independent
                )
                target = separate if isolated else regular
                target.append(item)
            if separate and regular:
                async with asyncio.TaskGroup() as group:
                    group.create_task(self._deliver_batch(separate, lease_token, deadline))
                    group.create_task(self._deliver_batch(regular, lease_token, deadline))
                return len(claimed)
        await self._deliver_batch(claimed, lease_token, deadline)
        return len(claimed)

    async def _deliver_batch(
        self, items: list[_Claimed], lease_token: UUID, deadline: float
    ) -> None:
        for item in items:
            # Не публикуем хвост медленной пачки по устаревшей аренде.
            # Остаток доступен для reclaim по lease_until без нового NOTIFY.
            if asyncio.get_running_loop().time() >= deadline:
                break
            await self._deliver(item, lease_token)

    async def purge_delivered(self) -> int:
        table = self._table
        cutoff = func.now() - timedelta(hours=self._settings.keep_delivered_hours)
        async with self._session_maker() as session, session.begin():
            # На большой таблице PostgreSQL может начать два сканирования с разных
            # страниц. Сериализуем очистки до захвата строк, иначе возможен дедлок.
            await session.execute(
                select(
                    func.pg_advisory_xact_lock(
                        func.hashtext("aiip_kit.outbox.purge"), func.hashtext(table.name)
                    )
                )
            )
            result = await session.execute(
                delete(table).where(
                    table.c.delivered_at.is_not(None), table.c.delivered_at < cutoff
                )
            )
        return int(getattr(result, "rowcount", 0) or 0)

    async def _claim(self, lease_token: UUID) -> list[_Claimed]:
        table = self._table
        now = func.now()
        due = (
            select(table.c.message_id)
            .where(
                table.c.delivered_at.is_(None),
                table.c.parked_at.is_(None),
                table.c.available_at <= now,
                or_(table.c.lease_until.is_(None), table.c.lease_until < now),
            )
            .order_by(table.c.available_at, table.c.message_id)
            .limit(self._settings.batch_size)
            .with_for_update(skip_locked=True)
        )
        async with self._session_maker() as session, session.begin():
            rows = await session.execute(
                update(table)
                .where(table.c.message_id.in_(due.scalar_subquery()))
                .values(
                    lease_token=lease_token,
                    lease_until=now + timedelta(seconds=self._settings.lease_seconds),
                )
                .returning(
                    table.c.message_id,
                    table.c.destination,
                    table.c.body,
                    table.c.headers,
                    table.c.attempts,
                    table.c.available_at,
                )
            )
            return [_Claimed(*row) for row in rows.all()]

    async def _deliver(self, item: _Claimed, lease_token: UUID) -> None:
        table = self._table
        owned = (table.c.message_id == item.message_id) & (table.c.lease_token == lease_token)
        try:
            message = MessageV1.model_validate(item.body)
            body = json.dumps(item.body, separators=(",", ":"), ensure_ascii=False).encode()
            await self._publisher.publish(
                Destination.from_json(item.destination), body, message, item.headers
            )
        except Exception as exc:
            attempts = item.attempts + 1
            parked = attempts >= self._settings.max_attempts or not isinstance(
                exc, DependencyUnavailableError
            )
            cause = exc.__cause__ if isinstance(exc, DependencyUnavailableError) else None
            error_code = type(cause or exc).__name__[:64]
            values: dict[str, object] = {
                "attempts": attempts,
                "lease_token": None,
                "lease_until": None,
                "last_error_code": error_code,
            }
            if parked:
                values["parked_at"] = func.now()
                log.error(
                    "Сообщение outbox отложено навсегда",
                    extra={
                        "event": "outbox.parked",
                        "outbox_message": {"id": str(item.message_id), "attempts": attempts},
                        "error": {"type": error_code},
                    },
                )
            else:
                values["available_at"] = func.now() + timedelta(seconds=self._backoff(attempts))
            async with self._session_maker() as session, session.begin():
                statement = update(table).where(owned).values(**values)
                if not parked:
                    # Другие реплики могут ждать более позднего истечения lease.
                    statement = statement.returning(func.pg_notify(NOTIFY_CHANNEL, ""))
                await session.execute(statement)
            return
        async with self._session_maker() as session, session.begin():
            await session.execute(
                update(table)
                .where(owned)
                .values(delivered_at=func.now(), lease_token=None, lease_until=None)
            )

    def _backoff(self, attempts: int) -> float:
        base = min(self._settings.max_backoff_seconds, 2**attempts)
        return base * random.uniform(0.5, 1.0)
