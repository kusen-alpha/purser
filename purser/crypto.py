"""AES-GCM payload encryption for sensitive fields."""

from __future__ import annotations

import base64
import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any

from purser.errors import BadConfig, BadPayload

logger = logging.getLogger("purser")


def _aesgcm(key: bytes) -> Any:
    """Create an AES-GCM cipher, importing ``cryptography`` on first use."""

    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    return AESGCM(key)


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"))


@dataclass(slots=True)
class SecretCodec:
    """Encrypts a configured subset of payload fields before persistence.

    The key is injected externally (env ``PURSER_SECRET_KEY``, base64 or raw
    16/24/32 bytes).  ``key_id`` is stored alongside ciphertext so keys can be
    rotated while old records remain readable: put retired keys in
    ``previous_keys`` and bump ``key_id`` to encrypt with the new one.
    """

    key: bytes | None = None
    key_id: str = "1"
    previous_keys: dict[str, bytes | str] = field(default_factory=dict)
    ephemeral: bool = field(default=False, init=False)
    _ring: dict[str, bytes] = field(default_factory=dict, init=False, repr=False)
    _warned_ephemeral: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.key is None:
            raw = os.environ.get("PURSER_SECRET_KEY")
            if raw:
                self.key = self._parse_key(raw)
            else:
                # Test/dev convenience only: an ephemeral key is generated.
                # The warning is deferred to the first real encryption, where
                # the unreadable-after-restart risk actually materializes.
                self.key = os.urandom(32)
                self.ephemeral = True
        if len(self.key) not in (16, 24, 32):
            raise BadConfig("PURSER_SECRET_KEY must be 16/24/32 bytes (or base64)")
        ring: dict[str, bytes] = {}
        for key_id, value in self.previous_keys.items():
            raw_key = self._parse_key(value) if isinstance(value, str) else value
            if len(raw_key) not in (16, 24, 32):
                raise BadConfig(
                    f"previous key {key_id!r} must be 16/24/32 bytes (or base64)"
                )
            ring[str(key_id)] = raw_key
        self._ring = ring

    @staticmethod
    def _parse_key(raw: str) -> bytes:
        candidate = raw.strip()
        key = candidate.encode("utf-8")
        if len(key) in (16, 24, 32):
            return key
        try:
            decoded = _unb64(candidate)
        except Exception:
            decoded = b""
        if len(decoded) in (16, 24, 32):
            return decoded
        raise BadConfig(
            "PURSER_SECRET_KEY must be 16/24/32 raw bytes or base64-encoded"
        )

    def encrypt_payload(
        self, payload: dict[str, Any], secret_fields: tuple[str, ...]
    ) -> dict[str, Any]:
        if not secret_fields:
            return dict(payload)
        if self.ephemeral and not self._warned_ephemeral:
            self._warned_ephemeral = True
            logger.warning(
                "PURSER_SECRET_KEY is not set; using an ephemeral key; "
                "encrypted payloads will be unreadable after restart"
            )
        stored: dict[str, Any] = {}
        enc: dict[str, Any] = {}
        for key, value in payload.items():
            if key in secret_fields:
                enc[key] = self._seal(value)
            else:
                stored[key] = value
        if enc:
            stored["_enc"] = enc
        return stored

    def decrypt_payload(
        self, stored: dict[str, Any], secret_fields: tuple[str, ...]
    ) -> dict[str, Any]:
        if not secret_fields:
            return dict(stored)
        payload = {k: v for k, v in stored.items() if k != "_enc"}
        enc = stored.get("_enc") or {}
        for key, sealed in enc.items():
            try:
                payload[key] = self._open(sealed)
            except Exception as exc:
                raise BadPayload(
                    f"cannot decrypt secret field {key!r} (key mismatch?)"
                ) from exc
        return payload

    def _seal(self, value: Any) -> dict[str, str]:
        key = self.key
        assert key is not None  # __post_init__ always installs a key
        aes = _aesgcm(key)
        nonce = os.urandom(12)
        # JSON keeps the field's type (int/float/bool/None/list/dict) intact
        # through the encrypt/decrypt round trip.
        plaintext = json.dumps(value, ensure_ascii=False).encode("utf-8")
        ct = aes.encrypt(nonce, plaintext, None)
        return {"k": self.key_id, "v": _b64(nonce + ct)}

    def _open(self, sealed: dict[str, str]) -> Any:
        key_id = str(sealed.get("k") or "")
        key: bytes | None = (
            self.key if key_id == self.key_id else self._ring.get(key_id)
        )
        if key is None:
            raise BadPayload(f"unknown key id {key_id!r}; cannot decrypt payload")
        blob = _unb64(sealed["v"])
        nonce, ct = blob[:12], blob[12:]
        aes = _aesgcm(key)
        return json.loads(aes.decrypt(nonce, ct, None).decode("utf-8"))


def mask_payload(payload: dict[str, Any]) -> dict[str, str]:
    return {k: "***" for k in payload} or {}


def load_or_create_key(store_path: str) -> bytes | None:
    """Return the 32-byte key persisted next to ``store_path``.

    Created on first use so payloads encrypted by a dev/test instance stay
    readable after a restart even without ``PURSER_SECRET_KEY``.  Returns
    ``None`` for in-memory stores or when the key file cannot be written.
    """

    if not store_path or store_path == ":memory:":
        return None
    keyfile = f"{store_path}.key"
    try:
        with open(keyfile, "rb") as fh:
            raw = fh.read()
    except FileNotFoundError:
        raw = None
    except OSError as exc:
        # A key file that exists but cannot be read must not be replaced:
        # a fresh key would make every stored payload undecryptable.
        raise BadConfig(f"cannot read key file {keyfile!r}: {exc}") from exc
    if raw is not None:
        if len(raw) != 32:
            raise BadConfig(f"corrupt key file {keyfile!r}: expected 32 bytes")
        return raw
    key = os.urandom(32)
    try:
        with open(keyfile, "wb") as fh:
            fh.write(key)
    except OSError as exc:
        raise BadConfig(f"cannot persist key file {keyfile!r}: {exc}") from exc
    return key
