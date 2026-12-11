"""Pool registry persistence for console-created pools."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from purser import Purser
from purser.config import (
    apply_adapter_defaults,
    parse_pool_config,
    pool_config_hash,
    resolve_pool_config,
)
from purser.errors import BadConfig

POOLS_FILE_ENV = "PURSER_POOLS_FILE"

logger = logging.getLogger("purser.ui")


def _pools_file() -> Path | None:
    raw = os.environ.get(POOLS_FILE_ENV)
    return Path(raw) if raw else None


def _pool_specs(ps: Purser) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for name, pool in ps.pools.items():
        config = pool.cfg.to_dict()
        config.pop("kind", None)
        entry: dict[str, Any] = {
            "name": name,
            "kind": pool.cfg.kind,
            "config": config,
            "config_hash": pool_config_hash(pool.cfg),
        }
        config_version = int(getattr(pool, "_config_version", 0) or 0)
        if config_version > 0:
            entry["config_version"] = config_version
            entry["adapter_manifest_id"] = getattr(
                pool, "_adapter_manifest_id", None
            )
        if pool.profile:
            entry["profile"] = pool.profile
        out.append(entry)
    return out


def save_pools(ps: Purser) -> None:
    """Write-through pool registry so console-created pools survive restarts."""

    path = _pools_file()
    if path is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        payload = json.dumps({"pools": _pool_specs(ps)}, ensure_ascii=False, indent=2)
        tmp.write_text(payload, encoding="utf-8")
        tmp.replace(path)
    except (OSError, BadConfig):
        logger.exception("failed to persist pool registry to %s", path)


async def load_pools(ps: Purser) -> None:
    path = _pools_file()
    if path is None or not path.exists():
        return
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.exception("failed to read pool registry %s", path)
        return
    specs = data.get("pools") if isinstance(data, dict) else None
    if not isinstance(specs, list):
        logger.warning("pool registry %s has no pools list", path)
        return
    for spec in specs:
        if not isinstance(spec, dict):
            continue
        name = spec.get("name")
        kind = spec.get("kind")
        if not name or not kind or await ps.get_pool(name, default=None) is not None:
            continue
        try:
            raw_config = parse_pool_config(spec.get("config") or {}, mode="create")
            expected_hash = spec.get("config_hash")
            if expected_hash is not None:
                # Resolve exactly as create_pool does before trusting the
                # registry hash.  The database head remains authoritative once
                # the runtime config poller is attached.
                resolved = resolve_pool_config(
                    kind,
                    profile=spec.get("profile"),
                    config=raw_config,
                    defaults={
                        "storage": ps.storage_kind,
                        "coordination": ps.coordination_kind,
                    },
                )
                resolved = apply_adapter_defaults(resolved, ps.adapters.get(kind))
                if pool_config_hash(resolved) != expected_hash:
                    raise ValueError("registry config hash does not match its content")
            await ps.create_pool(
                name,
                kind,
                config=raw_config,
                profile=spec.get("profile"),
            )
        except Exception:
            logger.exception("failed to restore pool %r from %s", name, path)
