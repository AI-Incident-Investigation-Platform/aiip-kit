"""Outbox, relay и inbox на настоящем Postgres: SKIP LOCKED, lease, ON CONFLICT."""

import asyncio
from collections.abc import AsyncIterator, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import aio_pika
import pytest
from aio_pika.exceptions import ChannelInvalidStateError
from sqlalchemy import MetaData, func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.waiting_utils import wait_for_logs
from testcontainers.postgres import PostgresContainer

from aiip_kit.catalog_guards import CatalogGuards, catalog_guard_table
from aiip_kit.errors import InboxConflictError
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.publisher import AmqpPublisher, FakePublisher
from aiip_kit.messaging.topology import Destination
from aiip_kit.outbox.inbox import InboxGuard
from aiip_kit.outbox.relay import OutboxRelay, RelaySettings
from aiip_kit.outbox.tables import inbox_table, outbox_table
from aiip_kit.outbox.writer import OutboxWriter

metadata = MetaData()
OUTBOX = outbox_table(metadata)
INBOX = inbox_table(metadata)
GUARDS = catalog_guard_table(metadata)
DESTINATION = Destination.event("incidents", "incident.created")


@pytest.fixture(scope="module")
def postgres() -> Iterator[PostgresContainer]:
    with PostgresContainer("postgres:18-alpine", driver="asyncpg") as container:
        yield container


@pytest.fixture
async def sessions(postgres: PostgresContainer) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(postgres.get_connection_url())
    async with engine.begin() as connection:
        await connection.run_sync(metadata.drop_all)
        await connection.run_sync(metadata.create_all)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


def event(n: int = 1) -> MessageV1:
    return MessageV1.event("incident.created", "incidents", {"n": n})


async def write(sessions: async_sessionmaker[AsyncSession], *messages: MessageV1) -> None:
    async with sessions() as session, session.begin():
        for message in messages:
            await OutboxWriter(OUTBOX).add(session, message, DESTINATION)


async def test_purge_serializes_before_scanning_rows(postgres: PostgresContainer) -> None:
    engine = create_async_engine(postgres.get_connection_url())
    table = outbox_table(MetaData(), "purge_outbox")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(table.create)
            await conn.execute(
                table.insert().values(
                    message_id=uuid4(),
                    destination={},
                    body={},
                    delivered_at=func.now() - timedelta(hours=25),
                )
            )
        async with (
            asyncio.timeout(10),
            engine.connect() as observer,
            engine.connect() as first,
            engine.connect() as second,
            asyncio.TaskGroup() as group,
        ):
            first_driver = (await first.get_raw_connection()).driver_connection
            second_driver = (await second.get_raw_connection()).driver_connection
            assert first_driver is not None and second_driver is not None
            first_pid = first_driver.get_server_pid()
            second_pid = second_driver.get_server_pid()
            observer_pid = await observer.scalar(select(func.pg_backend_pid()))
            await observer.execute(select(table.c.message_id).with_for_update())
            relay = OutboxRelay(async_sessionmaker(first), table, FakePublisher())
            other = OutboxRelay(async_sessionmaker(second), table, FakePublisher())
            try:
                a = group.create_task(relay.purge_delivered())
                first_wait = select(func.pg_blocking_pids(first_pid))
                while await observer.scalar(first_wait) != [observer_pid]:
                    assert not a.done()
                b = group.create_task(other.purge_delivered())
                second_wait = select(func.pg_blocking_pids(second_pid))
                while not (blockers := await observer.scalar(second_wait)):
                    assert not b.done()
                assert blockers == [first_pid]
                key = "hashtext('aiip_kit.outbox.purge'), hashtext('purge_outbox')"
                shared = text(f"SELECT pg_try_advisory_xact_lock_shared({key})")
                assert await observer.scalar(shared) is False
                waiting = await observer.scalar(
                    text(
                        "SELECT count(*) FROM pg_locks WHERE pid=:pid "
                        "AND locktype='advisory' AND NOT granted"
                    ),
                    {"pid": second_pid},
                )
                assert waiting == 1
            finally:
                await observer.rollback()
        assert (a.result(), b.result()) == (1, 0)
    finally:
        await engine.dispose()


@pytest.mark.parametrize("existing", [False, True])
async def test_catalog_guards_reject_stale_snapshot_and_lock_through_commit(
    sessions: async_sessionmaker[AsyncSession], existing: bool
) -> None:
    project, first, second = uuid4(), uuid4(), uuid4()
    async with sessions() as a, sessions() as b:
        writer = CatalogGuards(a, GUARDS)
        checker = CatalogGuards(b, GUARDS)
        if existing:
            await checker.advance_many(project, "service", [second, first])
            await b.commit()
        snapshot = await writer.snapshot(project, "service", [first, second, first])
        await a.commit()
        assert set(snapshot) == {first, second}
        await checker.advance(project, "service", second)
        await b.rollback()
        assert await writer.unchanged(project, "service", snapshot)
        await b.execute(text("SET LOCAL lock_timeout = '100ms'"))
        with pytest.raises(DBAPIError) as error:
            await checker.advance(project, "service", first)
        assert getattr(error.value.orig, "sqlstate", None) == "55P03"
        await b.rollback()
        await a.commit()
        await checker.advance(project, "environment", first)
        await checker.advance(uuid4(), "service", first)
        await b.commit()
        assert await writer.unchanged(project, "service", snapshot)
        await a.commit()
        await checker.advance(project, "service", second)
        await b.commit()
        assert not await writer.unchanged(project, "service", snapshot)
        await a.rollback()
        refreshed = await writer.snapshot(project, "service", [first, second])
        await a.commit()
        assert await writer.unchanged(project, "service", refreshed)


async def test_catalog_guards_check_last_batch(sessions: async_sessionmaker[AsyncSession]) -> None:
    project = uuid4()
    ids = sorted(uuid4() for _ in range(1001))
    async with sessions() as session:
        guards = CatalogGuards(session, GUARDS)
        await guards.advance_many(project, "service", ids)
        await session.commit()
        snapshot = await guards.snapshot(project, "service", ids)
        assert all(version.int for version in snapshot.values())
        await guards.advance(project, "service", ids[-1])
        await session.commit()
        assert not await guards.unchanged(project, "service", snapshot)


async def test_rolled_back_transaction_leaves_nothing(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    async with sessions() as session:
        await session.begin()
        await OutboxWriter(OUTBOX).add(session, event(), DESTINATION)
        await session.rollback()

    publisher = FakePublisher()
    assert await OutboxRelay(sessions, OUTBOX, publisher).run_once() == 0
    assert publisher.published == []


async def test_relay_publishes_once_and_marks_delivered(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    message = event()
    await write(sessions, message)
    publisher = FakePublisher()
    relay = OutboxRelay(sessions, OUTBOX, publisher)

    assert await relay.run_once() == 1
    assert await relay.run_once() == 0
    assert [m.message_id for _, m, _ in publisher.published] == [message.message_id]


async def test_independent_live_confirm_does_not_wait_for_domain_confirm(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    live = Destination.live("incidents", "project.test")
    started = asyncio.Event()
    release = asyncio.Event()

    class Publisher(FakePublisher):
        async def publish(
            self,
            destination: Destination,
            body: bytes,
            message: MessageV1,
            headers: Mapping[str, str],
        ) -> None:
            if destination == DESTINATION:
                await release.wait()
            await super().publish(destination, body, message, headers)
            if message.data["n"] == 2:
                started.set()

    async with sessions() as session, session.begin():
        for n, target in enumerate((DESTINATION, live, live)):
            await OutboxWriter(OUTBOX).add(session, event(n), target)
    publisher = Publisher()
    settings = RelaySettings(independent_exchange=live.exchange)
    relay = OutboxRelay(sessions, OUTBOX, publisher, settings)
    async with asyncio.TaskGroup() as group:
        task = group.create_task(relay.run_once())
        await asyncio.wait_for(started.wait(), 3)
        assert [m.data["n"] for _, m, _ in publisher.published] == [1, 2]
        assert not task.done()
        release.set()
    assert task.result() == 3
    assert await relay.run_once() == 0


async def test_parallel_relays_do_not_share_rows(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    await write(sessions, *(event(n) for n in range(40)))
    publisher = FakePublisher()
    settings = RelaySettings(batch_size=10)
    relays = [OutboxRelay(sessions, OUTBOX, publisher, settings) for _ in range(4)]

    while sum(await asyncio.gather(*(relay.run_once() for relay in relays))):
        pass

    ids = [m.message_id for _, m, _ in publisher.published]
    assert len(ids) == len(set(ids)) == 40


async def test_listener_recovers_commits_and_schedules_leases_and_retries(
    sessions: async_sessionmaker[AsyncSession], postgres: PostgresContainer
) -> None:
    publisher = FakePublisher()
    stop = asyncio.Event()
    subscribed = asyncio.Event()
    relay = OutboxRelay(sessions, OUTBOX, publisher)
    delayed, leased, missed, retry = (event(i) for i in range(4))
    await write(sessions, leased)
    async with sessions.begin() as session:
        await session.execute(update(OUTBOX).values(lease_until=func.now() + timedelta(seconds=1)))
    task = asyncio.create_task(
        relay.run(stop, postgres.get_connection_url(), channels={"test_ready": subscribed})
    )
    try:
        async with asyncio.timeout(12):
            await subscribed.wait()
            async with sessions.begin() as session:
                await OutboxWriter(OUTBOX).add(
                    session,
                    delayed,
                    DESTINATION,
                    available_at=datetime.now(UTC) + timedelta(milliseconds=300),
                )
            await asyncio.sleep(0.1)
            assert not publisher.published
            while len(publisher.published) < 2:
                await asyncio.sleep(0.02)
            assert {m.message_id for _, m, _ in publisher.published} == {
                leased.message_id,
                delayed.message_id,
            }
            subscribed.clear()
            async with sessions.begin() as session:
                assert await session.scalar(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname=current_database() "
                        "AND application_name='aiip-queue-listener'"
                    )
                )
            await write(sessions, missed)
            await subscribed.wait()
            while len(publisher.published) < 3:
                await asyncio.sleep(0.02)
            assert publisher.published[-1][1].message_id == missed.message_id
            publisher.fail_next = 1
            await write(sessions, retry)
            while len(publisher.published) < 4:
                await asyncio.sleep(0.02)
            assert publisher.published[-1][1].message_id == retry.message_id
            async with sessions() as session:
                assert (
                    await session.scalar(
                        select(OUTBOX.c.attempts).where(OUTBOX.c.message_id == retry.message_id)
                    )
                    == 1
                )
    finally:
        stop.set()
        await asyncio.wait_for(task, 3)


async def test_broker_failure_is_retried_later(sessions: async_sessionmaker[AsyncSession]) -> None:
    await write(sessions, event())
    publisher = FakePublisher()
    publisher.fail_next = 1
    relay = OutboxRelay(sessions, OUTBOX, publisher)

    await relay.run_once()
    async with sessions() as session:
        row = (await session.execute(select(OUTBOX))).one()
    assert row.attempts == 1 and row.delivered_at is None and row.parked_at is None

    async with sessions() as session, session.begin():
        await session.execute(update(OUTBOX).values(available_at=func.now()))
    await relay.run_once()
    assert len(publisher.published) == 1


async def test_channel_loss_retries_instead_of_parking(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    await write(sessions, event())
    async with sessions() as session, session.begin():
        await session.execute(update(OUTBOX).values(attempts=8))
    publisher = AmqpPublisher("amqp://localhost/")
    exchange = AsyncMock()
    exchange.publish.side_effect = ChannelInvalidStateError()
    with patch.object(publisher, "_exchange", return_value=exchange):
        assert await OutboxRelay(sessions, OUTBOX, publisher).run_once() == 1
    async with sessions() as session:
        row = (await session.execute(select(OUTBOX))).one()
        assert row.attempts == 9 and row.parked_at is None and row.lease_token is None
        assert row.last_error_code == "ChannelInvalidStateError"
        assert row.available_at > datetime.now(UTC)


async def test_return_and_reopen_with_real_broker(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    broker = DockerContainer("rabbitmq:4.3.5-alpine").with_exposed_ports(5672)
    broker.with_env("RABBITMQ_DEFAULT_USER", "test_only")
    broker.with_env("RABBITMQ_DEFAULT_PASS", "test_only")
    with broker:
        wait_for_logs(broker, "Server startup complete", timeout=45)
        url = f"amqp://test_only:test_only@{broker.get_container_host_ip()}:{broker.get_exposed_port(5672)}/"
        publisher = AmqpPublisher(url)
        message = event()
        await write(sessions, message)
        relay = OutboxRelay(sessions, OUTBOX, publisher)
        try:
            await relay.run_once()
            async with sessions() as session, session.begin():
                row = (await session.execute(select(OUTBOX))).one()
                assert row.last_error_code == "PublishError" and row.parked_at is None
                await session.execute(update(OUTBOX).values(available_at=func.now()))
            async with await aio_pika.connect(url) as connection:
                channel = await connection.channel()
                queue = await channel.declare_queue(exclusive=True)
                await queue.bind(DESTINATION.exchange, DESTINATION.routing_key)
                assert publisher._channel is not None
                await publisher._channel.close()
                await relay.run_once()
                received = await queue.get(timeout=3)
                assert received is not None and received.message_id == str(message.message_id)
                await received.ack()
                await publisher.close()
                await write(sessions, event())
                await relay.run_once()
                assert await queue.get(timeout=3, no_ack=True) is not None
        finally:
            await publisher.close()


async def test_inbox_accepts_once_and_flags_conflict(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    guard = InboxGuard(INBOX)
    message = event()

    async with sessions() as session, session.begin():
        assert await guard.accept(session, "notifications.incident_created", message)
    async with sessions() as session, session.begin():
        assert not await guard.accept(session, "notifications.incident_created", message)
    async with sessions() as session, session.begin():
        assert await guard.accept(session, "realtime.incident_created", message)

    changed = message.model_copy(update={"data": {"n": 2}})
    async with sessions() as session, session.begin():
        with pytest.raises(InboxConflictError):
            await guard.accept(session, "notifications.incident_created", changed)
