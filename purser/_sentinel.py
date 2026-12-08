"""Process-wide sentinel for omitted arguments on internal APIs."""

from __future__ import annotations

from typing import Any

__all__ = ["MISSING"]


class _Missing:
    """Type of :data:`MISSING`; compare with ``is``, never instantiate."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "MISSING"


MISSING: Any = _Missing()
