"""ResourceAdapter base class and registry."""

from __future__ import annotations

import hashlib
import inspect
import json
import uuid
import weakref
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, fields
from typing import Any, ClassVar, Generic, Literal

from purser.core.health import HealthReport
from purser.core.meta import ResourceMeta
from purser.core.resource import (
    AcquireRequest,
    CheckVerdict,
    Lease,
    Resource,
    ResourceT,
    UsageOutcome,
    declared_kind,
)
from purser.core.state import ResourceState
from purser.errors import BadConfig


@dataclass(slots=True)
class Validator:
    """One named validation check declared on a ResourceAdapter."""

    name: str
    fn: Callable[..., Awaitable[HealthReport]]
    both: bool = False


@dataclass(frozen=True, slots=True)
class FieldSpec:
    """Public schema for one typed payload field (the UI consumes this)."""

    name: str
    coerce: Callable[[Any], Any] | None = None
    required: bool = False
    secret: bool = False
    default: Any = None
    doc: str = ""


@dataclass(frozen=True, slots=True)
class ValidatorSpec:
    """Public schema for one named validation check."""

    name: str
    both: bool = False


@dataclass(frozen=True, slots=True)
class AdapterDefaults:
    """Pool-level defaults a ResourceAdapter contributes at pool creation."""

    max_slots: int | None = None
    secret_fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AdapterManifest:
    """Immutable adapter identity stored in ``adapter_manifests``.

    ``artifact_hash`` and ``schema_hash`` are supplied by the adapter author;
    deriving either from loaded Python objects would not be stable across
    processes.  ``manifest_id`` is the deterministic identity referenced by a
    config version and is not an extra database column.
    """

    kind: str
    version: str
    artifact_hash: str
    schema_hash: str
    protocol_version: int
    capabilities: tuple[str, ...]
    min_kernel: str
    max_kernel: str
    status: Literal["active", "retired"] = "active"
    # Importable implementation identity.  It is persisted so another process
    # can reject a manifest served by a different class before applying it.
    class_path: str = ""

    def __post_init__(self) -> None:
        if not isinstance(self.capabilities, tuple):
            raise BadConfig("manifest capabilities must be a tuple of strings")
        # Capability order is not semantic; normalize it so manifest identity
        # is stable across equivalent adapter declarations.
        object.__setattr__(self, "capabilities", tuple(sorted(self.capabilities)))

    @property
    def manifest_id(self) -> str:
        payload = {
            "kind": self.kind,
            "version": self.version,
            "artifact_hash": self.artifact_hash,
            "schema_hash": self.schema_hash,
            "protocol_version": self.protocol_version,
            "capabilities": list(self.capabilities),
            "min_kernel": self.min_kernel,
            "max_kernel": self.max_kernel,
            "status": self.status,
            "class_path": self.class_path,
        }
        canonical = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @property
    def capabilities_json(self) -> str:
        return json.dumps(
            list(self.capabilities), separators=(",", ":"), ensure_ascii=False
        )


@dataclass(frozen=True, slots=True)
class ControlEvent:
    """Durable v2 hook delivery.

    Re-delivery uses the same ``event_id`` (idempotency) and carries the
    resource allocation fence plus owner generation (fencing).  Adapters must
    persist/deduplicate their own external side effects before acknowledging a
    hook; the kernel cannot infer that guarantee from a no-op implementation.
    """

    event_id: str
    pool: str
    type: str
    aggregate_version: int
    rid: str | None
    intent_id: str | None
    fence: int
    owner_generation: int
    config_version: int
    payload_json: str

    @property
    def payload(self) -> dict[str, Any]:
        value = json.loads(self.payload_json)
        if not isinstance(value, dict):
            raise BadConfig("control event payload must be an object")
        return value


# Marker registry: decorated function -> Validator, consumed at class creation
# by ``ResourceAdapter.__init_subclass__``.  Unlike ``_payload_field_map`` there is
# no per-instance state here; checks are plain bound method calls.
_VALIDATOR_MARKS: dict[Callable[..., Awaitable[HealthReport]], Validator] = {}


def validator(
    name: str | None = None, *, both: bool = False
) -> Callable[
    [Callable[..., Awaitable[HealthReport]]],
    Callable[..., Awaitable[HealthReport]],
]:
    """Declare a named validation check on a ResourceAdapter.

    ``both=True`` checks run as part of lifecycle validation, before the
    adapter's own ``validate()``; a failing check short-circuits and follows the
    normal quarantine flow.  ``both=False`` checks only run on demand by name
    and never touch health or state.  ``name`` defaults to the method name.
    All checks are listed under ``GET /adapters`` so the console can invoke any
    of them by name.
    """

    def decorate(
        fn: Callable[..., Awaitable[HealthReport]],
    ) -> Callable[..., Awaitable[HealthReport]]:
        check_name = name or getattr(fn, "__name__", None)
        if not check_name:
            raise BadConfig("validator requires a non-empty name")
        if not inspect.iscoroutinefunction(fn):
            raise TypeError(f"validator {check_name!r} must be an async method")
        _VALIDATOR_MARKS[fn] = Validator(name=check_name, fn=fn, both=both)
        return fn

    return decorate


def _collect_validators(cls: type[ResourceAdapter[Any]]) -> dict[str, Validator]:
    """Merge named validators down the MRO, nearer classes overriding by name."""

    merged: dict[str, Validator] = {}
    for base in reversed(cls.__mro__[1:]):
        inherited = base.__dict__.get("_validators")
        if inherited:
            merged.update(inherited)
    declared: dict[str, Validator] = {}
    for value in cls.__dict__.values():
        spec = _VALIDATOR_MARKS.get(value)
        if spec is None:
            continue
        if spec.name in declared:
            raise BadConfig(
                f"duplicate validator name {spec.name!r} on {cls.__name__}"
            )
        declared[spec.name] = spec
    merged.update(declared)
    return merged


def rehydrate(resource: Resource, cls: type[ResourceT]) -> ResourceT:
    """Rebuild a generic stored Resource as a typed subclass."""

    values = {
        f.name: getattr(resource, f.name)
        for f in fields(Resource)
        if f.name != "_payload"
    }
    declared = declared_kind(cls)
    if declared is not None:
        values["kind"] = declared
    return cls(payload=deepcopy(resource._payload_view()), **values)


class _AdapterMeta(type):
    """Exposes the derived kind on the adapter class itself."""

    _kind: str

    @property
    def kind(cls) -> str:
        return cls._kind


_RESOURCE_KINDS: weakref.WeakKeyDictionary[type, str] = weakref.WeakKeyDictionary()


def _claim_resource_kind(
    resource_class: type[Resource], kind: str, owner: str
) -> None:
    existing = _RESOURCE_KINDS.get(resource_class)
    if existing is not None and existing != kind:
        raise BadConfig(
            f"{owner}: {resource_class.__name__} is already bound to kind "
            f"{existing!r}, not {kind!r}"
        )
    _RESOURCE_KINDS[resource_class] = kind


class ResourceAdapter(Generic[ResourceT], metaclass=_AdapterMeta):
    """One plugin per resource family, bound to exactly one Resource subclass.
    The kernel has zero knowledge of proxies, accounts etc.; everything
    type-specific flows through here.
    """

    class_path: ClassVar[str] = "purser.adapters.base.ResourceAdapter"
    default_slots: int = 1
    resource_class: ClassVar[type[Resource]] = Resource
    _kind: ClassVar[str] = ""
    secret_fields: tuple[str, ...] = ()
    _validators: ClassVar[dict[str, Validator]] = {}

    # Control-plane v2 is opt-in.  Empty/default values intentionally fail
    # local manifest validation rather than inventing an artifact identity.
    adapter_version: ClassVar[str] = ""
    artifact_hash: ClassVar[str] = ""
    schema_hash: ClassVar[str] = ""
    protocol_version: ClassVar[int] = 0
    capabilities: ClassVar[tuple[str, ...]] = ()
    min_kernel: ClassVar[str] = ""
    max_kernel: ClassVar[str] = ""
    manifest_status: ClassVar[Literal["active", "retired"]] = "active"
    control_hooks_idempotent: ClassVar[bool] = False
    control_hooks_fenced: ClassVar[bool] = False

    @property
    def kind(self) -> str:
        """Resource kind derived from ``resource_class``; read-only."""

        return type(self)._kind

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Bind the subclass to its Resource class and derive ``kind``.

        The kind lives on the Resource dataclass (``kind: str = "x"``); the
        adapter only points at the class.  Declaring ``kind`` here, omitting
        ``resource_class``, or reusing a class for a second kind fails at
        class creation.  ``secret_fields`` is derived from the bound class.
        """

        super().__init_subclass__(**kwargs)
        if "kind" in cls.__dict__:
            raise BadConfig(
                f"{cls.__name__}: declare kind on the Resource subclass, not "
                f"the adapter"
            )
        resource_class = cls.__dict__.get("resource_class")
        if resource_class is None:
            resource_class = getattr(cls, "resource_class", None)
        if resource_class is None or resource_class is Resource:
            raise BadConfig(
                f"{cls.__name__} must declare resource_class = <Resource subclass>"
            )
        if not isinstance(resource_class, type) or not issubclass(
            resource_class, Resource
        ):
            raise BadConfig(
                f"{cls.__name__}.resource_class must be a Resource subclass"
            )
        kind = declared_kind(resource_class)
        if kind is None:
            raise BadConfig(
                f"{cls.__name__}.resource_class must be a dataclass declaring "
                f'kind: str = "<kind>"'
            )
        _claim_resource_kind(resource_class, kind, cls.__name__)
        cls._kind = kind
        if "class_path" not in cls.__dict__:
            cls.class_path = f"{cls.__module__}.{cls.__qualname__}"
        cls._validators = _collect_validators(cls)
        if "secret_fields" in cls.__dict__:
            return
        cls.secret_fields = tuple(
            spec.name
            for spec in resource_class._payload_field_map.values()
            if spec.secret
        )

    async def run_validators(self, resource: Resource) -> HealthReport:
        """Run every ``both=True`` named check in declaration order, serially.

        Short-circuits on the first failure; the failing check's name is
        prefixed onto the error so callers can tell which check failed.
        """

        for check in self._validators.values():
            if not check.both:
                continue
            report = await check.fn(self, resource)
            if report.alive:
                continue
            detail = report.error or "check failed"
            return HealthReport(
                alive=False,
                latency_ms=report.latency_ms,
                error=f"{check.name}: {detail}",
                action=report.action,
            )
        return HealthReport.ok(latency_ms=1.0)

    async def validate_with_checks(self, resource: Resource) -> HealthReport:
        """Lifecycle validation composed with auto-run named checks.

        Auto checks run first; a failing check short-circuits into the same
        quarantine flow as ``validate()`` failing.  Types without auto checks
        behave exactly as before.
        """

        report = await self.run_validators(resource)
        if not report.alive:
            return report
        return await self.validate(resource)

    async def run_validator(self, resource: Resource, name: str) -> HealthReport:
        """Run one named check on demand; never writes health or state."""

        try:
            check = self._validators[name]
        except KeyError:
            raise BadConfig(
                f"unknown validator {name!r} on resource adapter {self.kind!r}"
            ) from None
        report = await check.fn(self, resource)
        if not report.alive and report.error is None:
            return HealthReport(
                alive=False,
                latency_ms=report.latency_ms,
                error=f"{check.name}: check failed",
                action=report.action,
            )
        return report

    async def generate(self, spec: dict[str, Any]) -> Resource:
        """Default spec -> resource mapping driven by ``resource_class``.

        Each ``spec`` key matching a declared field becomes a typed attribute;
        unknown keys land in the custom payload.  ``id`` and ``tags`` are
        lifted from the spec, a missing ``id`` becomes a uuid4 hex string, and
        ``adopt`` applies coercion, defaults and required checks.  Override
        when the mapping is not one-to-one or the id must be built otherwise.
        """

        if not isinstance(spec, dict):
            raise TypeError(f"spec must be a dict, got {type(spec).__name__}")
        spec = dict(spec)
        raw_tags = spec.get("tags", ()) or ()
        if isinstance(raw_tags, str):
            raise TypeError("spec['tags'] must be an iterable of strings, not a str")
        rid = spec.get("id")
        rid = str(rid).strip() if rid is not None else ""
        rid = rid or uuid.uuid4().hex
        tags = frozenset(raw_tags)
        spec.pop("id", None)
        spec.pop("tags", None)
        typed: dict[str, Any] = {}
        for name in getattr(self.resource_class, "_payload_field_map", {}):
            if name in spec:
                typed[name] = spec.pop(name)
        return self.adopt(
            self.resource_class(
                id=rid,
                kind=self.kind,
                tags=tags,
                payload=spec,
                **typed,
            )
        )

    def _typed(self, resource: Resource) -> Resource:
        if isinstance(resource, self.resource_class):
            return resource
        return rehydrate(resource, self.resource_class)

    def adopt(self, resource: Resource) -> Resource:
        """Validate and normalize a caller-built Resource on the import path.

        Dict records go through :meth:`generate`; this is the equivalent
        boundary for ``Resource`` instances handed to ``upsert``.
        Typed fields are rehydrated and required ones enforced here.
        """

        if resource.kind != self.kind:
            raise ValueError(
                f"resource kind {resource.kind!r} does not match type {self.kind!r}"
            )
        if not resource.id:
            raise ValueError("resource id must be non-empty")
        if not isinstance(resource.payload, dict):
            raise ValueError("resource payload must be a dict")
        resource.tags = frozenset(resource.tags or ())
        resource.meta = ResourceMeta(resource.meta or {})
        typed = self._typed(resource)
        typed.normalize_payload(require=True)
        return typed

    def hydrate(self, resource: Resource) -> Resource:
        """Return the typed view of a stored resource (read boundary).

        Storage is generic; the declared ``resource_class`` rebuilds the
        typed subclass so ``get``/``require``/``query`` hand callers the
        same shape they imported.  The stored ``kind`` is ignored: the
        adapter's kind is authoritative.
        """

        typed = self._typed(resource)
        typed.normalize_payload()
        return typed

    async def validate(self, resource: Resource) -> HealthReport:
        """Lifecycle validation: is the resource alive right now?

        Default trusts the resource (always alive); override with a real
        probe when the resource can go stale or get banned.
        """

        return HealthReport.ok(latency_ms=1.0)

    async def on_request_check(
        self, resource: Resource, req: AcquireRequest
    ) -> CheckVerdict:
        """Request-level check: can this resource serve *this* request?
        Default is a pass-through; subclasses return FAIL/BAN as needed."""

        return CheckVerdict.PASS

    async def on_release(self, resource: Resource, outcome: UsageOutcome) -> None:  # noqa: B027
        """Called after a lease returns with the reported usage outcome."""

    async def on_acquire(self, resource: Resource, lease: Lease) -> None:  # noqa: B027
        """Called right after a lease is granted (post-commit)."""

    async def on_renew(  # noqa: B027
        self, resource: Resource | None, lease: Lease
    ) -> None:
        """Called on each successful renewal/heartbeat.

        ``resource`` is the acquire-time snapshot and may be ``None`` for
        leases owned by another instance sharing the coordination plane.
        """

    async def before_release(  # noqa: B027
        self, resource: Resource, lease: Lease
    ) -> None:
        """Called before the lease is returned while the holder still owns it."""

    async def on_revoke(  # noqa: B027
        self, resource: Resource, lease: Lease, reason: str
    ) -> None:
        """Called after an admin force-revokes this lease."""

    async def on_lease_lost(self, resource: Resource, lease: Lease) -> None:  # noqa: B027
        """Called when the kernel gives up tracking a lease.

        Fires on heartbeat rejection or a vanished coordination token.
        """

    async def switch(self, resource: Resource) -> Resource | None:  # noqa: B027
        """Produce a replacement for ``resource``; ``None`` means no switch.

        Reserved extension point.  Subclasses either mutate ``resource`` in
        place and return it, or return a brand-new Resource.  The pool then
        persists the result: the same id updates the row in place, a new id
        imports the replacement and archives the old row.
        """

        return None

    async def on_state_changed(  # noqa: B027
        self,
        resource: Resource,
        old: ResourceState,
        new: ResourceState,
        reason: str,
    ) -> None:
        """Read-only observer hook; never alters the flow."""

    async def on_error(self, context: str, error: Exception) -> None:  # noqa: B027
        """Fires when a hook raises; never propagates into the kernel."""

    async def on_control_event(self, event: ControlEvent) -> None:
        """Handle one durable v2 event exactly once and within its fence.

        V2 adapters must override this hook, deduplicate ``event.event_id``,
        and reject stale ``fence`` / ``owner_generation`` values before any
        external side effect.  They must also explicitly declare both local
        guarantees; the default fails closed.
        """

        raise BadConfig(
            f"resource adapter {self.kind!r} does not support control-plane v2 hooks"
        )

    def manifest(self) -> AdapterManifest:
        """Build the declared manifest; validation is performed by control API."""

        return AdapterManifest(
            kind=self.kind,
            version=self.adapter_version,
            artifact_hash=self.artifact_hash,
            schema_hash=self.schema_hash,
            protocol_version=self.protocol_version,
            capabilities=tuple(self.capabilities),
            min_kernel=self.min_kernel,
            max_kernel=self.max_kernel,
            status=self.manifest_status,
            class_path=self.class_path,
        )

    def describe(self, resource: Resource) -> str:
        """Masked human-readable summary for UI/logs."""

        return f"{self.kind}:{resource.id} [{resource.state.value}]"

    def fields(self) -> list[FieldSpec]:
        """Declared typed payload fields in declaration order (public schema)."""

        return [
            FieldSpec(
                name=spec.name,
                coerce=spec.coerce,
                required=spec.required,
                secret=spec.secret,
                default=spec.default,
                doc=spec.doc,
            )
            for spec in getattr(self.resource_class, "_payload_field_map", {}).values()
        ]

    def validators(self) -> list[ValidatorSpec]:
        """Named validation checks in declaration order (public schema)."""

        return [
            ValidatorSpec(name=spec.name, both=spec.both)
            for spec in self._validators.values()
        ]

    def defaults(self) -> AdapterDefaults:
        """Pool-level defaults merged by create_pool / default_for."""

        return AdapterDefaults(
            max_slots=self.default_slots,
            secret_fields=self.secret_fields,
        )


class ResourceAdapterRegistry:
    """Runtime-registrable plugin registry keyed by kind."""

    def __init__(self) -> None:
        self._adapters: dict[str, ResourceAdapter[Any]] = {}
        self._bindings: dict[str, type[Resource]] = {}

    def register(self, adapter: ResourceAdapter[Any]) -> None:
        kind = adapter.kind
        if not kind:
            raise BadConfig("resource adapter must declare a non-empty kind")
        resource_class = getattr(adapter, "resource_class", None)
        if (
            not isinstance(resource_class, type)
            or not issubclass(resource_class, Resource)
            or resource_class is Resource
        ):
            raise BadConfig(
                f"resource adapter {kind!r} must bind a Resource subclass"
            )
        bound = self._bindings.get(kind)
        if bound is not None and bound is not resource_class:
            raise BadConfig(
                f"kind {kind!r} is already bound to {bound.__name__}; "
                f"cannot rebind it to {resource_class.__name__}"
            )
        self._bindings[kind] = resource_class
        self._adapters[kind] = adapter

    def unregister(self, kind: str) -> None:
        self._adapters.pop(kind, None)
        self._bindings.pop(kind, None)

    def get(self, kind: str) -> ResourceAdapter[Any]:
        try:
            return self._adapters[kind]
        except KeyError:
            raise BadConfig(f"unknown resource adapter {kind!r}") from None

    def __contains__(self, kind: str) -> bool:
        return kind in self._adapters

    def names(self) -> list[str]:
        return list(self._adapters)


_AdapterFactory = Callable[[], ResourceAdapter[Any]]


@dataclass(frozen=True, slots=True)
class _CatalogEntry:
    factory: _AdapterFactory
    resource_class: type[Resource]
    builtin: bool = False


# Process-wide default catalog: kind -> entry.  Builtin adapters are installed
# by ``purser.adapters`` at import time, so they are ordinary catalog entries
# instead of privileged kinds.  The catalog is shared (one per process); each
# Purser instantiates its own copy at construction, so instances never leak
# across Pursers.
_DEFAULT_ADAPTERS: dict[str, _CatalogEntry] = {}


def install_builtin_adapter(cls: type[ResourceAdapter[Any]]) -> None:
    """Add ``cls`` to the default catalog as a builtin entry."""

    kind = getattr(cls, "kind", "")
    if not kind:
        raise BadConfig("builtin resource adapter must declare a non-empty kind")
    _DEFAULT_ADAPTERS[kind] = _CatalogEntry(
        lambda: cls(), resource_class=cls.resource_class, builtin=True
    )


def register_default_adapter(
    target: type[ResourceAdapter[Any]] | None = None, **config: Any
) -> (
    type[ResourceAdapter[Any]]
    | Callable[[type[ResourceAdapter[Any]]], type[ResourceAdapter[Any]]]
):
    """Register a ResourceAdapter as a process-wide default (decorator).

    Every :class:`Purser` built afterwards instantiates its own copy from the
    registered factory, so type instances are never shared between Purser
    instances.  ``kind`` must be unique across the default catalog, including
    the builtin ``proxy`` / ``account`` entries.  Usable bare
    (``@register_default_adapter``) or with constructor config
    (``@register_default_adapter(probe_targets=[...])``).
    """

    def decorate(cls: type[ResourceAdapter[Any]]) -> type[ResourceAdapter[Any]]:
        kind = getattr(cls, "kind", "")
        if not kind:
            raise BadConfig("registered resource adapter must declare a non-empty kind")
        entry = _DEFAULT_ADAPTERS.get(kind)
        if entry is not None:
            origin = "builtin" if entry.builtin else "default"
            raise BadConfig(
                f"duplicate resource adapter kind {kind!r}: "
                f"{origin} adapter already in the default catalog"
            )
        def build() -> ResourceAdapter[Any]:
            return cls(**config) if config else cls()

        _DEFAULT_ADAPTERS[kind] = _CatalogEntry(
            build, resource_class=cls.resource_class
        )
        return cls

    if target is not None:
        return decorate(target)
    return decorate


def default_adapter_factories() -> dict[str, _AdapterFactory]:
    """Snapshot of the whole default catalog (builtins first, then globals)."""

    return {kind: entry.factory for kind, entry in _DEFAULT_ADAPTERS.items()}


def builtin_adapter_factories() -> dict[str, _AdapterFactory]:
    """Snapshot of the builtin entries only (``proxy`` / ``account``)."""

    return {
        kind: entry.factory
        for kind, entry in _DEFAULT_ADAPTERS.items()
        if entry.builtin
    }


def default_resource_types(mode: str = "global") -> dict[str, type[Resource]]:
    """Snapshot of kind -> resource class for the ``default_adapters`` subset."""

    if mode == "none":
        return {}
    return {
        kind: entry.resource_class
        for kind, entry in _DEFAULT_ADAPTERS.items()
        if mode != "builtin" or entry.builtin
    }


def clear_default_adapters() -> None:
    """Drop user-registered defaults; builtin entries stay installed.

    Test / hot-reload isolation should not need to rebuild ``proxy`` or
    ``account``; use ``Purser(default_adapters="none")`` to get an empty
    registry instead.
    """

    for kind, entry in list(_DEFAULT_ADAPTERS.items()):
        if not entry.builtin:
            del _DEFAULT_ADAPTERS[kind]
