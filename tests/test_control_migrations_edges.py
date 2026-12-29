from __future__ import annotations

import pytest

from purser.control.migrations import (
    MIGRATIONS,
    migrate_mysql,
    migration_checksum,
)
from purser.errors import SchemaMismatch


class FakeCursor:
    def __init__(self, conn: FakeMySqlConn) -> None:
        self.conn = conn
        self._sql = ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc) -> bool:
        return False

    async def execute(self, sql: str, params=None) -> None:
        self._sql = sql
        self.conn.executed.append((sql, params))
        if "INSERT INTO schema_migrations" in sql and params is not None:
            self.conn.inserted.append(tuple(params))

    async def fetchall(self):
        if "SELECT version, name, checksum FROM schema_migrations" in self._sql:
            return list(self.conn.applied)
        return []

    async def fetchone(self):
        if "SHOW COLUMNS" in self._sql:
            return (1,) if self.conn.has_columns else None
        return None


class FakeMySqlConn:
    def __init__(
        self,
        applied: list[tuple[int, str, str]] | None = None,
        *,
        has_columns: bool = False,
    ) -> None:
        self.applied = list(applied or [])
        self.has_columns = has_columns
        self.executed: list[tuple[str, object]] = []
        self.inserted: list[tuple] = []

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)


async def test_migrate_mysql_applies_and_verifies_all_migrations() -> None:
    conn = FakeMySqlConn()
    names = await migrate_mysql(conn)
    assert names == [migration.name for migration in MIGRATIONS]
    assert len(conn.inserted) == len(MIGRATIONS)
    assert any("CREATE TABLE IF NOT EXISTS schema_migrations" in sql for sql, _ in conn.executed)

    applied = [(row[1], row[2], row[3]) for row in conn.inserted]
    reapplied = FakeMySqlConn(applied)
    assert await migrate_mysql(reapplied) == []
    assert not reapplied.inserted


async def test_migrate_mysql_skips_existing_columns_and_rejects_tampering() -> None:
    conn = FakeMySqlConn(has_columns=True)
    await migrate_mysql(conn)
    assert not any(
        isinstance(sql, str) and sql.startswith("ALTER TABLE") and "ADD COLUMN" in sql
        for sql, _ in conn.executed
    )

    version, name, _ = (
        MIGRATIONS[0].version,
        MIGRATIONS[0].name,
        MIGRATIONS[0].checksum("mysql"),
    )
    tampered = FakeMySqlConn([(version, name, "0" * 64)])
    with pytest.raises(SchemaMismatch, match="checksum/name mismatch"):
        await migrate_mysql(tampered)

    with pytest.raises(SchemaMismatch, match="no mysql migration"):
        migration_checksum("mysql", 999)
