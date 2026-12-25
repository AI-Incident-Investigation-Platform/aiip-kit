"""Локальные версии для взаимной проверки ссылок между базами сервисов."""

from itertools import batched
from uuid import UUID, uuid4

from sqlalchemy import Column, MetaData, String, Table, Uuid, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


def catalog_guard_table(metadata: MetaData) -> Table:
    return Table(
        "catalog_guards",
        metadata,
        Column("project_id", Uuid, primary_key=True),
        Column("kind", String(16), primary_key=True),
        Column("target_id", Uuid, primary_key=True),
        Column("revision", Uuid, nullable=False),
    )


class CatalogGuards:
    """Снимок до HTTP, сверка под блокировкой до commit, смена версии при встречной проверке."""

    def __init__(self, session: AsyncSession, table: Table) -> None:
        self._session = session
        self._table = table

    async def snapshot(self, project_id: UUID, kind: str, ids: list[UUID]) -> dict[UUID, UUID]:
        if not ids:
            return {}
        # Невалидные ID клиента не должны создавать строки до проверки.
        c = self._table.c
        versions: dict[UUID, UUID] = {}
        for batch in batched(ids, 1000, strict=False):
            query = select(c.target_id, c.revision).where(
                c.project_id == project_id, c.kind == kind, c.target_id.in_(batch)
            )
            versions.update((await self._session.execute(query)).tuples().all())
        return {uid: versions.get(uid, UUID(int=0)) for uid in ids}

    async def unchanged(self, project_id: UUID, kind: str, snapshot: dict[UUID, UUID]) -> bool:
        if not snapshot:
            return True
        # Единый порядок и для новых, и для уже существующих ключей.
        for batch in batched(sorted(snapshot), 1000, strict=False):
            expected = {uid: snapshot[uid] for uid in batch}
            if not await self._lock_batch(project_id, kind, expected):
                return False
        return True

    async def _lock_batch(self, project_id: UUID, kind: str, snapshot: dict[UUID, UUID]) -> bool:
        statement = insert(self._table).values(
            [
                {"project_id": project_id, "kind": kind, "target_id": uid, "revision": UUID(int=0)}
                for uid in snapshot
            ]
        )
        # RETURNING берёт версию под блокировкой, включая результат встречного
        # изменения, которое зафиксировалось, пока мы ждали строку.
        c = self._table.c
        rows = await self._session.execute(
            statement.on_conflict_do_update(
                constraint=self._table.primary_key,
                set_={"revision": c.revision},
            ).returning(c.target_id, c.revision)
        )
        return dict(rows.tuples().all()) == snapshot

    async def advance(self, project_id: UUID, kind: str, target_id: UUID) -> None:
        await self.advance_many(project_id, kind, [target_id])

    async def advance_many(self, project_id: UUID, kind: str, ids: list[UUID]) -> None:
        for batch in batched(sorted(set(ids)), 1000, strict=False):
            await self._advance_batch(project_id, kind, batch)

    async def _advance_batch(self, project_id: UUID, kind: str, ids: tuple[UUID, ...]) -> None:
        statement = insert(self._table).values(
            [
                {"project_id": project_id, "kind": kind, "target_id": uid, "revision": uuid4()}
                for uid in ids
            ]
        )
        await self._session.execute(
            statement.on_conflict_do_update(
                constraint=self._table.primary_key, set_={"revision": statement.excluded.revision}
            )
        )
