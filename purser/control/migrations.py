"""Versioned SQLite and MySQL schema migrations for control-plane v2."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any, TypeAlias

from purser.errors import SchemaMismatch


@dataclass(frozen=True, slots=True)
class AddColumn:
    table: str
    column: str
    sqlite_definition: str
    mysql_definition: str

    def signature(self) -> str:
        return (
            f"ADD COLUMN {self.table}.{self.column}:"
            f"{self.sqlite_definition}:{self.mysql_definition}"
        )


Statement: TypeAlias = str | AddColumn


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    sqlite: tuple[Statement, ...]
    mysql: tuple[Statement, ...]

    def checksum(self, backend: str) -> str:
        statements = self.sqlite if backend == "sqlite" else self.mysql
        payload = "\n".join(
            item if isinstance(item, str) else item.signature()
            for item in statements
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _sqlite_table(body: str) -> str:
    sql = body.rstrip()
    return sql if sql.endswith(")") else sql + "\n)"


def _mysql_table(body: str) -> str:
    sql = body.rstrip()
    if not sql.endswith(")"):
        sql += "\n)"
    return sql + " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"


_SQLITE_MIGRATION = (
    AddColumn(
        "resources",
        "allocation_seq",
        "INTEGER NOT NULL DEFAULT 0",
        "BIGINT NOT NULL DEFAULT 0",
    ),
    AddColumn(
        "pool_bindings",
        "protocol_version",
        "INTEGER NOT NULL DEFAULT 1",
        "INT NOT NULL DEFAULT 1",
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS operation_intents (
            id TEXT NOT NULL PRIMARY KEY,
            pool TEXT NOT NULL,
            operation TEXT NOT NULL,
            idem_key TEXT NOT NULL,
            request_hash TEXT NOT NULL,
            request_json TEXT NOT NULL,
            result_json TEXT,
            status TEXT NOT NULL,
            expected_version INTEGER,
            fence INTEGER NOT NULL DEFAULT 0,
            owner_id TEXT NOT NULL,
            owner_generation INTEGER NOT NULL DEFAULT 0,
            lease_until REAL NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at REAL NOT NULL,
            error TEXT,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            finished_at REAL,
            UNIQUE (pool, operation, idem_key)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_intents_retry ON operation_intents(status, next_attempt_at)",
    "CREATE INDEX IF NOT EXISTS idx_intents_pool_created ON operation_intents(pool, created_at)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS consumer_holdings (
            pool TEXT NOT NULL,
            rid TEXT NOT NULL,
            token TEXT NOT NULL,
            consumer TEXT,
            slots INTEGER NOT NULL CHECK (slots > 0),
            status TEXT NOT NULL,
            started_at REAL NOT NULL,
            expires_at REAL NOT NULL,
            heartbeat_at REAL NOT NULL,
            priority INTEGER NOT NULL DEFAULT 0,
            use_limit INTEGER,
            used INTEGER NOT NULL DEFAULT 0,
            target TEXT,
            trace_id TEXT,
            intent_id TEXT NOT NULL,
            resource_fence INTEGER NOT NULL,
            owner_generation INTEGER NOT NULL DEFAULT 0,
            outcome TEXT,
            released_at REAL,
            lease_snapshot_ciphertext TEXT,
            PRIMARY KEY (pool, token)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_holdings_resource ON consumer_holdings(pool, rid, status)",
    "CREATE INDEX IF NOT EXISTS idx_holdings_consumer ON consumer_holdings(pool, consumer, status)",
    "CREATE INDEX IF NOT EXISTS idx_holdings_expiry ON consumer_holdings(expires_at)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS consumer_counters (
            pool TEXT NOT NULL,
            consumer TEXT NOT NULL,
            active_count INTEGER NOT NULL DEFAULT 0 CHECK (active_count >= 0),
            version INTEGER NOT NULL DEFAULT 0,
            updated_at REAL NOT NULL,
            PRIMARY KEY (pool, consumer)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS mutex_holdings (
            pool TEXT NOT NULL,
            consumer TEXT NOT NULL,
            mutex_group TEXT NOT NULL,
            rid TEXT NOT NULL,
            token TEXT NOT NULL,
            fence INTEGER NOT NULL,
            PRIMARY KEY (pool, consumer, mutex_group)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS affinity_stats (
            pool TEXT NOT NULL,
            affinity_key TEXT NOT NULL,
            rid TEXT NOT NULL,
            score REAL NOT NULL DEFAULT 0,
            last_used_at REAL NOT NULL,
            version INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (pool, affinity_key, rid)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_affinity_score ON affinity_stats(pool, affinity_key, score DESC)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS pool_config_heads (
            pool TEXT NOT NULL PRIMARY KEY,
            kind TEXT NOT NULL,
            current_version INTEGER NOT NULL DEFAULT 0,
            target_version INTEGER,
            status TEXT NOT NULL DEFAULT 'draft',
            adapter_manifest_id TEXT,
            updated_at REAL NOT NULL
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS pool_config_versions (
            pool TEXT NOT NULL,
            version INTEGER NOT NULL,
            base_version INTEGER,
            config_json TEXT NOT NULL,
            config_hash TEXT NOT NULL,
            adapter_manifest_id TEXT,
            status TEXT NOT NULL,
            created_by TEXT NOT NULL,
            created_at REAL NOT NULL,
            published_at REAL,
            PRIMARY KEY (pool, version),
            UNIQUE (pool, config_hash)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS adapter_manifests (
            kind TEXT NOT NULL,
            version TEXT NOT NULL,
            artifact_hash TEXT NOT NULL,
            schema_hash TEXT NOT NULL,
            protocol_version INTEGER NOT NULL,
            capabilities_json TEXT NOT NULL,
            min_kernel TEXT NOT NULL,
            max_kernel TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at REAL NOT NULL,
            PRIMARY KEY (kind, version),
            UNIQUE (kind, artifact_hash, schema_hash)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS control_instances (
            pool TEXT NOT NULL,
            instance_id TEXT NOT NULL,
            config_version INTEGER NOT NULL DEFAULT 0,
            adapter_manifest_id TEXT,
            status TEXT NOT NULL,
            last_seen_at REAL NOT NULL,
            PRIMARY KEY (pool, instance_id)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS pool_events (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            pool TEXT NOT NULL,
            type TEXT NOT NULL,
            rid TEXT,
            intent_id TEXT,
            aggregate_version INTEGER NOT NULL DEFAULT 0,
            data TEXT NOT NULL,
            trace_id TEXT,
            created_at REAL NOT NULL
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_pool_events_pool_seq ON pool_events(pool, seq)",
    "CREATE INDEX IF NOT EXISTS idx_pool_events_type_seq ON pool_events(pool, type, seq)",
    "CREATE INDEX IF NOT EXISTS idx_pool_events_created ON pool_events(created_at)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS usage_facts (
            id TEXT NOT NULL PRIMARY KEY,
            pool TEXT NOT NULL,
            token TEXT NOT NULL,
            kind TEXT NOT NULL,
            rid TEXT NOT NULL,
            consumer TEXT,
            target TEXT,
            outcome TEXT NOT NULL,
            used INTEGER NOT NULL,
            slots INTEGER NOT NULL,
            started_at REAL NOT NULL,
            released_at REAL NOT NULL,
            duration_ms INTEGER NOT NULL,
            intent_id TEXT NOT NULL,
            rolled_up_at REAL,
            UNIQUE (pool, token)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_usage_facts_released ON usage_facts(released_at)",
    "CREATE INDEX IF NOT EXISTS idx_usage_facts_rollup ON usage_facts(rolled_up_at)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS usage_rollups (
            grain TEXT NOT NULL,
            bucket_start INTEGER NOT NULL,
            pool TEXT NOT NULL,
            kind TEXT NOT NULL,
            dimension TEXT NOT NULL,
            dimension_key TEXT NOT NULL,
            releases INTEGER NOT NULL DEFAULT 0,
            used INTEGER NOT NULL DEFAULT 0,
            slots INTEGER NOT NULL DEFAULT 0,
            outcomes_json TEXT NOT NULL,
            updated_at REAL NOT NULL,
            PRIMARY KEY (grain, bucket_start, pool, kind, dimension, dimension_key)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_usage_rollups_pool ON usage_rollups(pool, grain, bucket_start)",
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS validation_jobs (
            pool TEXT NOT NULL,
            job_id TEXT NOT NULL,
            status TEXT NOT NULL,
            total INTEGER NOT NULL,
            done INTEGER NOT NULL DEFAULT 0,
            alive INTEGER NOT NULL DEFAULT 0,
            failed INTEGER NOT NULL DEFAULT 0,
            skipped INTEGER NOT NULL DEFAULT 0,
            operator TEXT NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            finished_at REAL,
            PRIMARY KEY (pool, job_id)
        )
        """
    ),
    _sqlite_table(
        """
        CREATE TABLE IF NOT EXISTS validation_job_items (
            pool TEXT NOT NULL,
            job_id TEXT NOT NULL,
            rid TEXT NOT NULL,
            status TEXT NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 0,
            owner_id TEXT,
            owner_generation INTEGER NOT NULL DEFAULT 0,
            lease_until REAL,
            fence INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            started_at REAL,
            finished_at REAL,
            PRIMARY KEY (pool, job_id, rid)
        )
        """
    ),
    "CREATE INDEX IF NOT EXISTS idx_validation_items_lease ON validation_job_items(status, lease_until)",
)

_MYSQL_MIGRATION = (
    AddColumn(
        "resources",
        "allocation_seq",
        "INTEGER NOT NULL DEFAULT 0",
        "BIGINT NOT NULL DEFAULT 0",
    ),
    AddColumn(
        "pool_bindings",
        "protocol_version",
        "INTEGER NOT NULL DEFAULT 1",
        "INT NOT NULL DEFAULT 1",
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS operation_intents (
            id CHAR(36) NOT NULL,
            pool VARCHAR(64) NOT NULL,
            operation VARCHAR(32) NOT NULL,
            idem_key VARCHAR(255) NOT NULL,
            request_hash CHAR(64) NOT NULL,
            request_json MEDIUMTEXT NOT NULL,
            result_json MEDIUMTEXT NULL,
            status VARCHAR(32) NOT NULL,
            expected_version BIGINT NULL,
            fence BIGINT NOT NULL DEFAULT 0,
            owner_id VARCHAR(128) NOT NULL,
            owner_generation BIGINT NOT NULL DEFAULT 0,
            lease_until DOUBLE NOT NULL,
            attempts INT NOT NULL DEFAULT 0,
            next_attempt_at DOUBLE NOT NULL,
            error TEXT NULL,
            created_at DOUBLE NOT NULL,
            updated_at DOUBLE NOT NULL,
            finished_at DOUBLE NULL,
            PRIMARY KEY (id),
            UNIQUE KEY uq_intents_idem (pool, operation, idem_key),
            KEY idx_intents_retry (status, next_attempt_at),
            KEY idx_intents_pool_created (pool, created_at)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS consumer_holdings (
            pool VARCHAR(64) NOT NULL,
            rid VARCHAR(255) NOT NULL,
            token CHAR(64) NOT NULL,
            consumer VARCHAR(255) NULL,
            slots INT NOT NULL,
            status VARCHAR(32) NOT NULL,
            started_at DOUBLE NOT NULL,
            expires_at DOUBLE NOT NULL,
            heartbeat_at DOUBLE NOT NULL,
            priority INT NOT NULL DEFAULT 0,
            use_limit INT NULL,
            used BIGINT NOT NULL DEFAULT 0,
            target VARCHAR(512) NULL,
            trace_id VARCHAR(128) NULL,
            intent_id CHAR(36) NOT NULL,
            resource_fence BIGINT NOT NULL,
            owner_generation BIGINT NOT NULL DEFAULT 0,
            outcome VARCHAR(32) NULL,
            released_at DOUBLE NULL,
            lease_snapshot_ciphertext MEDIUMTEXT NULL,
            PRIMARY KEY (pool, token),
            KEY idx_holdings_resource (pool, rid, status),
            KEY idx_holdings_consumer (pool, consumer, status),
            KEY idx_holdings_expiry (expires_at),
            CONSTRAINT ck_holdings_slots CHECK (slots > 0)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS consumer_counters (
            pool VARCHAR(64) NOT NULL,
            consumer VARCHAR(255) NOT NULL,
            active_count BIGINT NOT NULL DEFAULT 0,
            version BIGINT NOT NULL DEFAULT 0,
            updated_at DOUBLE NOT NULL,
            PRIMARY KEY (pool, consumer),
            CONSTRAINT ck_consumer_count CHECK (active_count >= 0)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS mutex_holdings (
            pool VARCHAR(64) NOT NULL,
            consumer VARCHAR(255) NOT NULL,
            mutex_group VARCHAR(255) NOT NULL,
            rid VARCHAR(255) NOT NULL,
            token CHAR(64) NOT NULL,
            fence BIGINT NOT NULL,
            PRIMARY KEY (pool, consumer, mutex_group)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS affinity_stats (
            pool VARCHAR(64) NOT NULL,
            affinity_key VARCHAR(255) NOT NULL,
            rid VARCHAR(255) NOT NULL,
            score DOUBLE NOT NULL DEFAULT 0,
            last_used_at DOUBLE NOT NULL,
            version BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (pool, affinity_key, rid),
            KEY idx_affinity_score (pool, affinity_key, score DESC)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS pool_config_heads (
            pool VARCHAR(64) NOT NULL,
            kind VARCHAR(64) NOT NULL,
            current_version BIGINT NOT NULL DEFAULT 0,
            target_version BIGINT NULL,
            status VARCHAR(32) NOT NULL DEFAULT 'draft',
            adapter_manifest_id VARCHAR(255) NULL,
            updated_at DOUBLE NOT NULL,
            PRIMARY KEY (pool)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS pool_config_versions (
            pool VARCHAR(64) NOT NULL,
            version BIGINT NOT NULL,
            base_version BIGINT NULL,
            config_json MEDIUMTEXT NOT NULL,
            config_hash CHAR(64) NOT NULL,
            adapter_manifest_id VARCHAR(255) NULL,
            status VARCHAR(32) NOT NULL,
            created_by VARCHAR(128) NOT NULL,
            created_at DOUBLE NOT NULL,
            published_at DOUBLE NULL,
            PRIMARY KEY (pool, version),
            UNIQUE KEY uq_config_hash (pool, config_hash)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS adapter_manifests (
            kind VARCHAR(64) NOT NULL,
            version VARCHAR(64) NOT NULL,
            artifact_hash CHAR(64) NOT NULL,
            schema_hash CHAR(64) NOT NULL,
            protocol_version INT NOT NULL,
            capabilities_json MEDIUMTEXT NOT NULL,
            min_kernel VARCHAR(64) NOT NULL,
            max_kernel VARCHAR(64) NOT NULL,
            status VARCHAR(32) NOT NULL,
            created_at DOUBLE NOT NULL,
            PRIMARY KEY (kind, version),
            UNIQUE KEY uq_adapter_artifact (kind, artifact_hash, schema_hash)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS control_instances (
            pool VARCHAR(64) NOT NULL,
            instance_id VARCHAR(128) NOT NULL,
            config_version BIGINT NOT NULL DEFAULT 0,
            adapter_manifest_id VARCHAR(255) NULL,
            status VARCHAR(32) NOT NULL,
            last_seen_at DOUBLE NOT NULL,
            PRIMARY KEY (pool, instance_id)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS pool_events (
            seq BIGINT NOT NULL AUTO_INCREMENT,
            event_id CHAR(36) NOT NULL,
            pool VARCHAR(64) NOT NULL,
            type VARCHAR(64) NOT NULL,
            rid VARCHAR(255) NULL,
            intent_id CHAR(36) NULL,
            aggregate_version BIGINT NOT NULL DEFAULT 0,
            data MEDIUMTEXT NOT NULL,
            trace_id VARCHAR(128) NULL,
            created_at DOUBLE NOT NULL,
            PRIMARY KEY (seq),
            UNIQUE KEY uq_pool_events_id (event_id),
            KEY idx_pool_events_pool_seq (pool, seq),
            KEY idx_pool_events_type_seq (pool, type, seq),
            KEY idx_pool_events_created (created_at)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS usage_facts (
            id CHAR(36) NOT NULL,
            pool VARCHAR(64) NOT NULL,
            token CHAR(64) NOT NULL,
            kind VARCHAR(64) NOT NULL,
            rid VARCHAR(255) NOT NULL,
            consumer VARCHAR(255) NULL,
            target VARCHAR(512) NULL,
            outcome VARCHAR(32) NOT NULL,
            used BIGINT NOT NULL,
            slots INT NOT NULL,
            started_at DOUBLE NOT NULL,
            released_at DOUBLE NOT NULL,
            duration_ms BIGINT NOT NULL,
            intent_id CHAR(36) NOT NULL,
            rolled_up_at DOUBLE NULL,
            PRIMARY KEY (id),
            UNIQUE KEY uq_usage_token (pool, token),
            KEY idx_usage_facts_released (released_at),
            KEY idx_usage_facts_rollup (rolled_up_at)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS usage_rollups (
            grain VARCHAR(16) NOT NULL,
            bucket_start BIGINT NOT NULL,
            pool VARCHAR(64) NOT NULL,
            kind VARCHAR(64) NOT NULL,
            dimension VARCHAR(32) NOT NULL,
            dimension_key VARCHAR(255) NOT NULL,
            releases BIGINT NOT NULL DEFAULT 0,
            used BIGINT NOT NULL DEFAULT 0,
            slots BIGINT NOT NULL DEFAULT 0,
            outcomes_json MEDIUMTEXT NOT NULL,
            updated_at DOUBLE NOT NULL,
            PRIMARY KEY (grain, bucket_start, pool, kind, dimension, dimension_key),
            KEY idx_usage_rollups_pool (pool, grain, bucket_start)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS validation_jobs (
            pool VARCHAR(64) NOT NULL,
            job_id VARCHAR(128) NOT NULL,
            status VARCHAR(32) NOT NULL,
            total INT NOT NULL,
            done INT NOT NULL DEFAULT 0,
            alive INT NOT NULL DEFAULT 0,
            failed INT NOT NULL DEFAULT 0,
            skipped INT NOT NULL DEFAULT 0,
            operator VARCHAR(128) NOT NULL,
            created_at DOUBLE NOT NULL,
            updated_at DOUBLE NOT NULL,
            finished_at DOUBLE NULL,
            PRIMARY KEY (pool, job_id)
        )
        """
    ),
    _mysql_table(
        """
        CREATE TABLE IF NOT EXISTS validation_job_items (
            pool VARCHAR(64) NOT NULL,
            job_id VARCHAR(128) NOT NULL,
            rid VARCHAR(255) NOT NULL,
            status VARCHAR(32) NOT NULL,
            attempt INT NOT NULL DEFAULT 0,
            owner_id VARCHAR(128) NULL,
            owner_generation BIGINT NOT NULL DEFAULT 0,
            lease_until DOUBLE NULL,
            fence BIGINT NOT NULL DEFAULT 0,
            error TEXT NULL,
            started_at DOUBLE NULL,
            finished_at DOUBLE NULL,
            PRIMARY KEY (pool, job_id, rid),
            KEY idx_validation_items_lease (status, lease_until)
        )
        """
    ),
)

MIGRATIONS = (
    Migration(
        version=1,
        name="control_plane_v2",
        sqlite=_SQLITE_MIGRATION,
        mysql=_MYSQL_MIGRATION,
    ),
    Migration(
        version=2,
        name="adapter_manifest_class_path",
        sqlite=(
            AddColumn(
                "adapter_manifests",
                "class_path",
                "TEXT NOT NULL DEFAULT ''",
                "VARCHAR(512) NOT NULL DEFAULT ''",
            ),
        ),
        mysql=(
            AddColumn(
                "adapter_manifests",
                "class_path",
                "TEXT NOT NULL DEFAULT ''",
                "VARCHAR(512) NOT NULL DEFAULT ''",
            ),
        ),
    ),
    Migration(
        version=3,
        name="config_adapter_version_identity",
        sqlite=(
            "ALTER TABLE pool_config_versions RENAME TO pool_config_versions_v1",
            """
            CREATE TABLE pool_config_versions (
                pool TEXT NOT NULL,
                version INTEGER NOT NULL,
                base_version INTEGER,
                config_json TEXT NOT NULL,
                config_hash TEXT NOT NULL,
                adapter_manifest_id TEXT,
                status TEXT NOT NULL,
                created_by TEXT NOT NULL,
                created_at REAL NOT NULL,
                published_at REAL,
                PRIMARY KEY (pool, version)
            )
            """,
            """
            INSERT INTO pool_config_versions (
                pool, version, base_version, config_json, config_hash,
                adapter_manifest_id, status, created_by, created_at, published_at
            )
            SELECT pool, version, base_version, config_json, config_hash,
                   adapter_manifest_id, status, created_by, created_at, published_at
            FROM pool_config_versions_v1
            """,
            "DROP TABLE pool_config_versions_v1",
            """
            CREATE UNIQUE INDEX uq_config_version_identity
            ON pool_config_versions(pool, config_hash, COALESCE(adapter_manifest_id, ''))
            """,
        ),
        mysql=(
            """
            ALTER TABLE pool_config_versions
                DROP INDEX uq_config_hash,
                ADD UNIQUE KEY uq_config_version_identity
                    (pool, config_hash, adapter_manifest_id)
            """,
        ),
    ),
)


SCHEMA_VERSION = MIGRATIONS[-1].version


def migration_checksum(backend: str, version: int) -> str:
    for migration in MIGRATIONS:
        if migration.version == version:
            return migration.checksum(backend)
    raise SchemaMismatch(f"no {backend} migration at version {version}")


def _verify_applied(
    backend: str,
    version: int,
    name: str,
    checksum: str,
) -> None:
    expected = migration_checksum(backend, version)
    expected_name = next(item.name for item in MIGRATIONS if item.version == version)
    if name != expected_name or checksum != expected:
        raise SchemaMismatch(
            f"{backend} migration {version} checksum/name mismatch; "
            "restore the expected schema before starting"
        )


def _sqlite_has_column(conn: Any, table: str, column: str) -> bool:
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return any(str(row[1]) == column for row in rows)


def migrate_sqlite(conn: Any) -> list[str]:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            backend TEXT NOT NULL,
            version INTEGER NOT NULL,
            name TEXT NOT NULL,
            checksum TEXT NOT NULL,
            applied_at REAL NOT NULL,
            PRIMARY KEY (backend, version),
            UNIQUE (backend, name)
        )
        """
    )
    rows = conn.execute(
        "SELECT version, name, checksum FROM schema_migrations WHERE backend = ?",
        ("sqlite",),
    ).fetchall()
    applied = {int(row[0]): (str(row[1]), str(row[2])) for row in rows}
    completed: list[str] = []
    for migration in MIGRATIONS:
        checksum = migration.checksum("sqlite")
        existing = applied.get(migration.version)
        if existing is not None:
            _verify_applied("sqlite", migration.version, existing[0], existing[1])
            continue
        with conn:
            for statement in migration.sqlite:
                if isinstance(statement, AddColumn):
                    if _sqlite_has_column(conn, statement.table, statement.column):
                        continue
                    sql = (
                        f"ALTER TABLE {statement.table} ADD COLUMN "
                        f"{statement.column} {statement.sqlite_definition}"
                    )
                else:
                    sql = statement
                conn.execute(sql)
            conn.execute(
                "INSERT INTO schema_migrations "
                "(backend, version, name, checksum, applied_at) VALUES (?, ?, ?, ?, ?)",
                ("sqlite", migration.version, migration.name, checksum, _unix_now()),
            )
        completed.append(migration.name)
    return completed


async def _mysql_has_column(conn: Any, table: str, column: str) -> bool:
    async with conn.cursor() as cur:
        await cur.execute(f"SHOW COLUMNS FROM `{table}` LIKE %s", (column,))
        return await cur.fetchone() is not None


async def migrate_mysql(conn: Any) -> list[str]:
    async with conn.cursor() as cur:
        await cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                backend VARCHAR(16) NOT NULL,
                version INT NOT NULL,
                name VARCHAR(128) NOT NULL,
                checksum CHAR(64) NOT NULL,
                applied_at DOUBLE NOT NULL,
                PRIMARY KEY (backend, version),
                UNIQUE KEY uq_schema_migrations_name (backend, name)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
            """
        )
        await cur.execute(
            "SELECT version, name, checksum FROM schema_migrations WHERE backend = %s",
            ("mysql",),
        )
        rows = await cur.fetchall()
    applied = {int(row[0]): (str(row[1]), str(row[2])) for row in rows}
    completed: list[str] = []
    for migration in MIGRATIONS:
        checksum = migration.checksum("mysql")
        existing = applied.get(migration.version)
        if existing is not None:
            _verify_applied("mysql", migration.version, existing[0], existing[1])
            continue
        for statement in migration.mysql:
            if isinstance(statement, AddColumn):
                if await _mysql_has_column(conn, statement.table, statement.column):
                    continue
                sql = (
                    f"ALTER TABLE `{statement.table}` ADD COLUMN "
                    f"`{statement.column}` {statement.mysql_definition}"
                )
            else:
                sql = statement
            async with conn.cursor() as cur:
                await cur.execute(sql)
        async with conn.cursor() as cur:
            await cur.execute(
                "INSERT INTO schema_migrations "
                "(backend, version, name, checksum, applied_at) VALUES (%s, %s, %s, %s, %s)",
                ("mysql", migration.version, migration.name, checksum, _unix_now()),
            )
        completed.append(migration.name)
    return completed


def _unix_now() -> float:
    import time

    return time.time()
