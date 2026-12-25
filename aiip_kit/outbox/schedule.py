import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress

import asyncpg

log = logging.getLogger(__name__)


async def listen(dsn: str, channels: Mapping[str, asyncio.Event]) -> None:
    """Сначала подписка, затем сверка БД: commit в разрыве соединения не потеряется."""
    retry = 1
    while True:
        disconnected = asyncio.Event()
        connection = None
        try:
            connection = await asyncpg.connect(
                dsn.replace("postgresql+asyncpg://", "postgresql://", 1),
                timeout=5,
                command_timeout=10,
                server_settings={"application_name": "aiip-queue-listener"},
            )
            connection.add_termination_listener(lambda _, done=disconnected: done.set())
            for name, wake in channels.items():
                await connection.add_listener(name, lambda *_, signal=wake: signal.set())
            for wake in channels.values():
                wake.set()
            retry = 1
            await disconnected.wait()
        except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            log.warning(
                "Не удалось подписаться на очередь", extra={"error_type": type(exc).__name__}
            )
        finally:
            if connection is not None:
                connection.terminate()
        log.warning("Восстанавливаем подписку на очередь", extra={"retry_seconds": retry})
        await asyncio.sleep(retry)
        retry = min(30, retry * 2)


async def run_scheduled(
    stop: asyncio.Event,
    wake: asyncio.Event,
    process: Callable[[], Awaitable[float | None]],
    cleanup: Callable[[], Awaitable[object]] | None = None,
    cleanup_interval: float | None = None,
) -> None:
    """Будим очередь только по сигналу или сроку задачи. Уборка независима от выдачи."""
    loop = asyncio.get_running_loop()
    if cleanup is not None and cleanup_interval is None:
        raise ValueError("Для очистки нужен интервал")
    purge_at = loop.time() if cleanup is not None else None
    due_at: float | None = None
    stopping = asyncio.create_task(stop.wait())
    try:
        while not stop.is_set():
            if wake.is_set() or (due_at is not None and due_at <= loop.time()):
                # Сигнал во время выдачи должен остаться до следующего прохода.
                wake.clear()
                try:
                    delay = await process()
                    due_at = None if delay is None else loop.time() + delay
                except Exception:
                    log.exception("Ошибка обработки очереди", extra={"event": "queue.failed"})
                    with suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), 1)
                    wake.set()
                    continue
            if stop.is_set():
                break
            if purge_at is not None and loop.time() >= purge_at:
                assert cleanup is not None and cleanup_interval is not None
                try:
                    await cleanup()
                except Exception:
                    log.exception("Ошибка очистки очереди", extra={"event": "queue.cleanup_failed"})
                purge_at = loop.time() + cleanup_interval
            deadline = min((t for t in (purge_at, due_at) if t is not None), default=None)
            if wake.is_set() or (deadline is not None and deadline <= loop.time()):
                continue
            signal = asyncio.create_task(wake.wait())
            try:
                await asyncio.wait(
                    (stopping, signal),
                    timeout=None if deadline is None else deadline - loop.time(),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                signal.cancel()
                await asyncio.gather(signal, return_exceptions=True)
    finally:
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)
