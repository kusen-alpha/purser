"""Published examples and their claimed signatures must stay executable-valid."""

from __future__ import annotations

import ast
import inspect
import re
import textwrap
from pathlib import Path

from purser.pool.admin import PoolAdminView
from purser.pool.pool import ResourcePool

ROOT = Path(__file__).resolve().parents[1]
CODE_BLOCK = re.compile(r"```python\n(.*?)```", re.S)


def _docs() -> str:
    paths = (
        ROOT / "docs" / "reference" / "api-cheatsheet.md",
        ROOT / "docs" / "guides" / "facades.md",
        ROOT / "docs" / "guides" / "lease-lifecycle.md",
    )
    return "\n".join(path.read_text(encoding="utf-8") for path in paths)


def test_python_code_blocks_compile() -> None:
    blocks = CODE_BLOCK.findall(_docs())
    assert blocks, "expected at least one python block"
    for block in blocks:
        ast.parse(textwrap.dedent(block))


def test_reconfigure_is_documented_as_synchronous() -> None:
    assert not inspect.iscoroutinefunction(ResourcePool.reconfigure)
    assert "await pool.reconfigure" not in _docs()


def test_admin_method_count_matches_docs() -> None:
    names = {name for name in dir(PoolAdminView) if not name.startswith("_")}
    assert len(names) == 19
    assert "`ResourcePool` 19 项" in _docs()


def test_scheduler_docstring_matches_registered_tasks() -> None:
    import purser.core.scheduler as scheduler_module
    from purser.config import MAINTENANCE_NAMES

    assert len(MAINTENANCE_NAMES) == 8
    assert "eight" in (scheduler_module.__doc__ or "")
