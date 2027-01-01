import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from uuid import UUID

import pytest
from fakeredis import FakeAsyncRedis

from aiip_kit.access.checker import (
    AclCacheWriter,
    DragonflyAccessChecker,
    FakeAccessChecker,
)
from aiip_kit.access.model import AclSnapshot, Principal
from aiip_kit.access.source import FakeAclSource
from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)

NOW = 1_790_000_000_000


@pytest.fixture
async def redis() -> AsyncIterator[FakeAsyncRedis]:
    client = FakeAsyncRedis()
    yield client
    await client.aclose()


def snapshot(
    project_id: UUID,
    user_id: UUID,
    *,
    role: str | None = "developer",
    permissions: tuple[str, ...] = ("project.read", "incident.manage"),
    acl_version: int = 1,
    observed_at_ms: int = NOW,
    state: str = "active",
) -> AclSnapshot:
    return AclSnapshot.from_json(
        {
            "project_id": str(project_id),
            "user_id": str(user_id),
            "project_state": state,
            "lifecycle_version": 1,
            "acl_version": acl_version,
            "member": {"role_key": role, "version": acl_version} if role else None,
            "role": {"key": role, "version": 1, "permissions": list(permissions)} if role else None,
            "observed_at_ms": observed_at_ms,
            "fresh_until_ms": observed_at_ms + 5000,
        }
    )


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> int:
        return self.now


async def live_session(redis: FakeAsyncRedis, principal: Principal) -> None:
    await redis.set(f"auth:session:{principal.session_id}", 1)


async def test_fresh_cache_answers_without_projects(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id))
    source = FakeAclSource()
    checker = DragonflyAccessChecker(redis, source, clock_ms=Clock())

    grant = await checker.require(principal, project_id, "incident.manage")

    assert grant.role_key == "developer"
    assert grant.permissions == {"project.read", "incident.manage"}
    assert source.calls == 0


@pytest.mark.parametrize("oldest", ["project", "member", "role"])
async def test_delayed_cache_hit_rechecks_earliest_deadline(
    redis: FakeAsyncRedis, oldest: str
) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    key = project_id, principal.user_id
    await AclCacheWriter(redis).store(snapshot(*key, observed_at_ms=NOW + 100))
    members = f"projects:members:{project_id}"
    name, field = {
        "project": (members, "$project"),
        "member": (members, str(principal.user_id)),
        "role": (f"projects:roles:{project_id}", "developer"),
    }[oldest]
    raw = await redis.hget(name, field)
    assert raw is not None
    value = json.loads(raw)
    value.update(observed_at_ms=NOW, fresh_until_ms=NOW + 5000)
    await redis.hset(name, field, json.dumps(value))
    source = FakeAclSource({key: snapshot(*key, role=None, acl_version=2, observed_at_ms=NOW + 1)})
    clock = iter((NOW + 5000, NOW + 5001, NOW + 5001))
    checker = DragonflyAccessChecker(redis, source, clock_ms=lambda: next(clock))

    with pytest.raises(ProjectNotFoundError):
        await checker.grant(principal, project_id)
    assert source.calls == 1


@pytest.mark.parametrize("denial", ["inactive", "not_member"])
async def test_delayed_cache_denial_refreshes_access(redis: FakeAsyncRedis, denial: str) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    key = project_id, principal.user_id
    old = snapshot(*key, state="deleting") if denial == "inactive" else snapshot(*key, role=None)
    await AclCacheWriter(redis).store(old)
    source = FakeAclSource({key: snapshot(*key, acl_version=2, observed_at_ms=NOW + 5001)})
    clock = iter((NOW + 5000, NOW + 5001, NOW + 5001))
    checker = DragonflyAccessChecker(redis, source, clock_ms=lambda: next(clock))

    grant = await checker.require(principal, project_id, "project.read")

    assert grant.role_key == "developer"
    assert source.calls == 1


async def test_missing_permission_is_denied(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id))
    checker = DragonflyAccessChecker(redis, FakeAclSource(), clock_ms=Clock())

    with pytest.raises(PermissionDeniedError) as denied:
        await checker.require(principal, project_id, "member.manage")

    assert denied.value.permission == "member.manage"


async def test_closed_session_is_not_authenticated(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id))
    checker = DragonflyAccessChecker(redis, FakeAclSource(), clock_ms=Clock())

    with pytest.raises(NotAuthenticatedError):
        await checker.grant(principal, project_id)


async def test_stale_cache_asks_projects_once_for_parallel_requests(
    redis: FakeAsyncRedis,
) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id))
    clock = Clock()
    clock.now = NOW + 6000
    key = (project_id, principal.user_id)
    source = FakeAclSource({key: snapshot(*key, observed_at_ms=clock.now)})
    checker = DragonflyAccessChecker(redis, source, clock_ms=clock)

    grants = await asyncio.gather(*(checker.grant(principal, project_id) for _ in range(5)))

    assert {grant.role_key for grant in grants} == {"developer"}
    assert source.calls == 1


async def test_expired_snapshot_cannot_authorize_after_a_slow_refresh(
    redis: FakeAsyncRedis,
) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    clock = Clock()
    key = (project_id, principal.user_id)
    source = FakeAclSource({key: snapshot(*key)})
    checker = DragonflyAccessChecker(redis, source, clock_ms=clock)
    clock.now += 5001
    with pytest.raises(DependencyUnavailableError):
        await checker.grant(principal, project_id)
    source.snapshots[key] = snapshot(*key, observed_at_ms=clock.now)
    assert (await checker.grant(principal, project_id)).has("project.read")


async def test_cancelled_leader_does_not_cancel_another_request(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    started = asyncio.Event()
    release = asyncio.Event()

    class Source:
        async def fetch(self, project_id: UUID, user_id: UUID) -> AclSnapshot:
            started.set()
            await release.wait()
            return snapshot(project_id, user_id)

    checker = DragonflyAccessChecker(redis, Source(), clock_ms=Clock())
    async with asyncio.timeout(3):
        leader = asyncio.create_task(checker.grant(principal, project_id))
        await started.wait()
        follower = asyncio.create_task(checker.grant(principal, project_id))
        await asyncio.sleep(0)
        leader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await leader
        release.set()
        assert (await follower).has("project.read")


@pytest.mark.parametrize("count", [1, 8, 32])
async def test_cancelled_waiters_do_not_report_handled_acl_failure(
    redis: FakeAsyncRedis, count: int
) -> None:
    started, joined, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    key = uuid.uuid4(), uuid.uuid4()
    calls = 0

    class Source:
        async def fetch(self, project_id: UUID, user_id: UUID) -> AclSnapshot:
            nonlocal calls
            calls += 1
            if calls == 1:
                started.set()
                await release.wait()
                raise DependencyUnavailableError("projects")
            return snapshot(project_id, user_id)

    checker = DragonflyAccessChecker(redis, Source(), clock_ms=Clock())

    async def join() -> AclSnapshot:
        joined.set()
        return await checker._fetch(*key)

    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    errors: list[str] = []
    loop.set_exception_handler(lambda _, context: errors.append(context["message"]))
    try:
        async with asyncio.timeout(3):
            leader = asyncio.create_task(checker._fetch(*key))
            await started.wait()
            for _ in range(count):
                joined.clear()
                waiter = asyncio.create_task(join())
                await joined.wait()
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
            joined.clear()
            follower = asyncio.create_task(join())
            await joined.wait()
            release.set()
            for task in (leader, follower):
                with pytest.raises(DependencyUnavailableError):
                    await task
            assert calls == 1
            assert await checker._fetch(*key) == snapshot(*key)
            assert calls == 2
    finally:
        loop.set_exception_handler(previous)
    assert not errors


async def test_stale_cache_without_projects_is_refused(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id))
    clock = Clock()
    clock.now = NOW + 6000
    source = FakeAclSource()
    source.available = False
    checker = DragonflyAccessChecker(redis, source, clock_ms=clock)

    with pytest.raises(DependencyUnavailableError):
        await checker.grant(principal, project_id)


async def test_removed_member_gets_not_found(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    writer = AclCacheWriter(redis)
    await writer.store(snapshot(project_id, principal.user_id))
    await writer.store(
        snapshot(project_id, principal.user_id, role=None, acl_version=2, observed_at_ms=NOW + 10)
    )
    checker = DragonflyAccessChecker(redis, FakeAclSource(), clock_ms=Clock())

    with pytest.raises(ProjectNotFoundError):
        await checker.grant(principal, project_id)


async def test_old_read_does_not_restore_removed_access(redis: FakeAsyncRedis) -> None:
    project_id, user_id = uuid.uuid4(), uuid.uuid4()
    writer = AclCacheWriter(redis)
    await writer.store(snapshot(project_id, user_id, role=None, acl_version=2))

    written = await writer.store(
        snapshot(project_id, user_id, acl_version=1, observed_at_ms=NOW + 1)
    )

    member = await redis.hget(f"projects:members:{project_id}", str(user_id))
    assert member is not None and b'"deleted": true' in member
    assert written == 1  # только роль: членство и проект старее записанных


async def test_deleting_project_is_not_found(redis: FakeAsyncRedis) -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    await live_session(redis, principal)
    await AclCacheWriter(redis).store(snapshot(project_id, principal.user_id, state="deleting"))
    checker = DragonflyAccessChecker(redis, FakeAclSource(), clock_ms=Clock())

    with pytest.raises(ProjectNotFoundError):
        await checker.grant(principal, project_id)


async def test_fake_checker_follows_same_rules() -> None:
    project_id, principal = uuid.uuid4(), Principal(uuid.uuid4(), uuid.uuid4())
    checker = FakeAccessChecker()
    checker.allow(project_id, principal.user_id, "project.read")

    assert (await checker.require(principal, project_id, "project.read")).has("project.read")
    with pytest.raises(PermissionDeniedError):
        await checker.require(principal, project_id, "incident.manage")
    checker.remove(project_id, principal.user_id)
    with pytest.raises(ProjectNotFoundError):
        await checker.grant(principal, project_id)
