import asyncio

from aiip_kit.outbox.schedule import run_scheduled


async def test_wake_during_processing_survives_and_idle_cleanup_does_not_claim() -> None:
    wake = asyncio.Event()
    stop = asyncio.Event()
    idle = asyncio.Event()
    claims = 0
    cleanups = 0

    async def process() -> None:
        nonlocal claims
        claims += 1
        if claims == 1:
            wake.set()
        else:
            idle.set()

    async def cleanup() -> None:
        nonlocal cleanups
        cleanups += 1

    wake.set()
    task = asyncio.create_task(run_scheduled(stop, wake, process, cleanup, 0.1))
    try:
        await asyncio.wait_for(idle.wait(), 1)
        await asyncio.sleep(1.15)
        assert claims == 2
        assert cleanups >= 2
    finally:
        stop.set()
        await asyncio.wait_for(task, 1)
