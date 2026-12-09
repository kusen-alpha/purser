"""Account resource adapter: manual validation by default, hooks exposed."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Any

from purser.adapters.base import ResourceAdapter
from purser.core.health import HealthReport
from purser.core.meta import ResourceMeta
from purser.core.resource import PayloadField, Resource


@dataclass(slots=True)
class AccountResource(Resource):
    """Typed account resource; ``payload`` merges these fields with custom keys."""

    kind: str = "account"
    username: Annotated[str | None, PayloadField()] = None
    email: Annotated[str | None, PayloadField()] = None
    password: Annotated[str | None, PayloadField(secret=True)] = None
    cookie: Annotated[str | None, PayloadField(secret=True)] = None
    access_token: Annotated[str | None, PayloadField(secret=True)] = None
    refresh_token: Annotated[str | None, PayloadField(secret=True)] = None


class AccountAdapter(ResourceAdapter):
    default_slots = 4
    resource_class = AccountResource

    async def generate(self, spec: dict[str, Any]) -> Resource:
        username = spec.get("username") or spec.get("email") or spec.get("id")
        if not username:
            raise ValueError("account spec requires username/email/id")
        payload = {k: v for k, v in spec.items() if v is not None}
        rid = spec.get("id") or f"account://{username}"
        return self.adopt(
            self.resource_class(
                id=rid,
                kind=self.kind,
                payload=payload,
                tags=frozenset(spec.get("tags") or ()),
                meta=ResourceMeta({"source": spec["source"]}) if spec.get("source") else ResourceMeta(),
                username=spec.get("username"),
                email=spec.get("email"),
                password=spec.get("password"),
                cookie=spec.get("cookie"),
                access_token=spec.get("access_token"),
                refresh_token=spec.get("refresh_token"),
            )
        )

    async def validate(self, resource: Resource) -> HealthReport:
        # Design decision S3: accounts are manual-marked by default and never
        # hit the network unless a subclass overrides validate/on_request_check.
        return HealthReport.ok()
