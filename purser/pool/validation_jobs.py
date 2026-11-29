"""Bounded store of asynchronous validation jobs."""

from __future__ import annotations

from typing import Any


class ValidationJobs:
    """Job records keyed by batch id; oldest terminal jobs are pruned first."""

    def __init__(self) -> None:
        self.jobs: dict[str, dict[str, Any]] = {}

    def __len__(self) -> int:
        return len(self.jobs)

    def put(self, job_id: str, job: dict[str, Any]) -> None:
        self.jobs[job_id] = job

    def get(self, job_id: str) -> dict[str, Any] | None:
        return self.jobs.get(job_id)

    def values(self) -> list[dict[str, Any]]:
        return list(self.jobs.values())

    def terminal_ids(self) -> list[str]:
        return [
            job_id
            for job_id, job in sorted(
                self.jobs.items(), key=lambda item: item[1].get("updated_at", 0)
            )
            if job.get("status") in ("completed", "cancelled")
        ]

    def discard(self, job_id: str) -> None:
        self.jobs.pop(job_id, None)
