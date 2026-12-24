"""Signed Buzz presence and typing events for the gateway adapter.

Kind:20001 (ephemeral, WebSocket-only — the HTTP bridge rejects ephemeral kinds) carries a bare
status string; the relay stores it in Redis with a 180 s TTL (three 60 s heartbeat windows), so a
single missed heartbeat cannot flap presence and a crash expires within three minutes. It is the
only source of an agent's displayed status. Kind:10100 is deliberately NOT written here: it is the
replaceable agent profile whose content the relay reads for ``channel_add_policy`` (and mobile for
``respond_to``), so publishing a status record there would replace those settings. Kind:20002 is
the ephemeral typing indicator, channel-scoped by an ``h`` tag and optionally thread-scoped by an
``e`` ``reply`` ref.

All events are signed with the same dependency-free BIP-340 signer used for NIP-42 AUTH
(``nostr_auth.py``) — no new dependencies.
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Optional


def _nostr_auth():
    """The sibling BIP-340 signer (package-relative when available, else loaded by path — the test
    loader imports adapter files as bare modules without package context)."""
    try:
        from . import nostr_auth
        return nostr_auth
    except ImportError:
        import importlib.util
        from pathlib import Path

        path = Path(__file__).with_name("nostr_auth.py")
        spec = importlib.util.spec_from_file_location("plugin_adapter_buzz_nostr_auth", path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


def build_signed_event(
    private_key: str, kind: int, content: str, tags: Optional[list] = None,
) -> dict[str, Any]:
    """Serialize + sign one Nostr event (same canonical form as the NIP-42 AUTH events)."""
    _nostr = _nostr_auth()

    pubkey = _nostr.public_key_hex(private_key)
    timestamp = int(time.time())
    tags = list(tags or [])
    serialized = json.dumps(
        [0, pubkey, timestamp, kind, tags, content], separators=(",", ":"), ensure_ascii=False
    ).encode()
    event_id = hashlib.sha256(serialized).digest()
    return {
        "id": event_id.hex(),
        "pubkey": pubkey,
        "created_at": timestamp,
        "kind": kind,
        "tags": tags,
        "content": content,
        "sig": _nostr.schnorr_sign(event_id, private_key).hex(),
    }


def presence_event(private_key: str, status: str) -> dict[str, Any]:
    """Kind:20001 — bare status string (``online``/``away``/``offline``), no tags (desktop format)."""
    return build_signed_event(private_key, 20001, status)


def typing_event(
    private_key: str, channel_id: str, thread_root: Optional[str] = None,
) -> dict[str, Any]:
    """Kind:20002 — ephemeral typing indicator scoped to one channel via the ``h`` tag.

    With *thread_root* (the root event id of the thread being answered), an ``e`` ref carrying the
    ``reply`` marker is appended so the desktop client renders the pulse in that thread's panel
    instead of the channel timeline. The client (``buzz-app/src/features/relay/typing.ts``)
    silently drops malformed refs, so the tag shape must be exact: a 4-element
    ``["e", <64-hex id>, "", "reply"]``; exactly one ``reply`` ref is the minimal valid
    thread-scoped pulse. Without a thread root the event is byte-identical to the channel-scoped
    form it has always been."""
    tags: list = [["h", str(channel_id)]]
    if thread_root:
        tags.append(["e", str(thread_root), "", "reply"])
    return build_signed_event(private_key, 20002, "", tags=tags)
