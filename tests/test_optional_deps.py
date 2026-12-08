"""Packaging contract: importing purser never requires optional libraries.

``pypurser`` only depends on ``cryptography`` (and ``tzdata`` on Windows), and
even those are imported lazily.  A plain install must import cleanly; missing
libraries only fail at the point of use (mysql/redis backends, serve).
"""

from __future__ import annotations

import subprocess
import sys

_OPTIONAL = (
    "aiomysql",
    "cryptography",
    "fastapi",
    "redis",
    "uvicorn",
)


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )


def test_import_purser_without_optional_dependencies() -> None:
    blockers = "\n".join(f"sys.modules[{mod!r}] = None" for mod in _OPTIONAL)
    proc = _run(f"import sys\n{blockers}\nimport purser\nassert purser.__version__\n")
    assert proc.returncode == 0, proc.stderr


def test_serve_parsing_needs_no_server_libraries() -> None:
    proc = _run(
        "import sys\n"
        "sys.modules['fastapi'] = None\n"
        "sys.modules['uvicorn'] = None\n"
        "import purser.launcher\n"
        "purser.launcher._parser().parse_args(['serve'])\n"
    )
    assert proc.returncode == 0, proc.stderr
