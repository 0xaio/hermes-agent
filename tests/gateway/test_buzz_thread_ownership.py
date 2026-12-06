"""Per-thread ACTIVE ADDRESSEE (owner) gating for the Buzz adapter.

Production bug (2026-12-06): ``_joined_threads`` made every thread an identity ever
posted into hear EVERY un-mentioned follow-up, so in multi-agent channels a ping to
@AgentB drew replies from every previously-active agent (cross-talk). The fix tracks
a per-thread owner — the pubkey the thread's latest explicit address named — and an
un-mentioned follow-up dispatches ONLY to the owner.

Covers the owner-spec acceptance criteria:
1. Root mentions @X -> un-mentioned follow-ups dispatch to X only.
2. Follow-up explicitly mentioning @Y hands the thread over; later follow-ups go to Y.
3. A message mentioning both X and Y dispatches to both; ownership goes to the last.
4. Un-mentioned message in a thread with no owner -> no dispatch.
5. ``thread_require_mention=true`` -> ownership follow-ups need a fresh mention.
6. DM path and reply-to-own-message behavior unchanged.
7. Ownership survives a simulated restart (cursor persistence + history re-seed).

Uses the real adapter module (no gateway process) with synthetic NIP-10 events shaped
like live relay traffic, following tests/gateway/test_buzz_thread_topology.py.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest
from unittest.mock import AsyncMock

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_buzz_module():
    path = REPO_ROOT / "plugins" / "platforms" / "buzz" / "adapter.py"
    spec = importlib.util.spec_from_file_location("plugin_adapter_buzz_ownership", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_buzz_mod = _load_buzz_module()
BuzzAdapter = _buzz_mod.BuzzAdapter

CHANNEL = "ccc2bc1a-7a82-5a8f-8c4e-57a070cbe7cd"
CHIP = "9fd5c7ba6d3ef224da78f541e0fcb9c50f72cc63edb19aae76ac6a0474dfa860"  # agent X, "Chip"
BUDDY = "b" * 64  # agent Y, "Buddy"
HUMAN = "d" * 64  # a human user (role "member", never bot-guarded)
ROOT_EVT = "a" * 64
FOLLOW_EVT = "e" * 64
HANDOFF_EVT = "f" * 64
RELAY = "https://test.relay"


@pytest.fixture(autouse=True)
def _no_ambient_env(monkeypatch, tmp_path):
    for var in (
        "BUZZ_RELAY_URL", "BUZZ_CHANNELS", "BUZZ_HOME_CHANNEL",
        "BUZZ_POLL_INTERVAL", "BUZZ_CLI_PATH", "BUZZ_CREDENTIALS_FILE",
        "BUZZ_ALLOWED_USERS", "BUZZ_ALLOW_ALL_USERS", "BUZZ_PRIVATE_KEY",
        "BUZZ_REQUIRE_MENTION", "BUZZ_THREAD_REQUIRE_MENTION",
        "BUZZ_REPLY_IN_THREAD", "BUZZ_REPLY_TO_MODE", "BUZZ_TRANSPORT",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(_buzz_mod, "_DEFAULT_CREDENTIALS_DIR", tmp_path / "no-creds")
    yield


class _FakeRelay:
    """Minimal ``buzz`` CLI backend: channel members, display names, canned history."""

    NAMES = {CHIP: "Chip", BUDDY: "Buddy"}

    def __init__(self, history=None):
        self.history = list(history or [])

    async def __call__(self, args, *, input_text=None):
        if args[:2] == ["channels", "members"]:
            rows = [
                {"pubkey": CHIP, "role": "bot"},
                {"pubkey": BUDDY, "role": "bot"},
                {"pubkey": HUMAN, "role": "member"},
            ]
            return 0, json.dumps(rows), ""
        if args[:2] == ["users", "get"] and "--pubkey" in args:
            name = self.NAMES.get(args[args.index("--pubkey") + 1].lower(), "")
            return 0, json.dumps([{"display_name": name}] if name else []), ""
        if args[:2] == ["messages", "get"]:
            return 0, json.dumps(self.history), ""
        return 0, "[]", ""


def _make_agent(pubkey, display_name, extra=None, relay=None):
    from gateway.config import PlatformConfig

    cfg = PlatformConfig(enabled=True, extra={"relay_url": RELAY, **(extra or {})})
    adapter = BuzzAdapter(cfg)
    adapter._self_pubkey = pubkey
    adapter._self_npub = _buzz_mod.hex_to_npub(pubkey)
    adapter._display_name = display_name
    adapter._private_key = "nsec1test"
    adapter._channel_state[CHANNEL] = adapter._new_channel_state("group")
    adapter._run_cli = relay if relay is not None else _FakeRelay()
    adapter._message_handler = AsyncMock()
    adapter.handle_message = AsyncMock()
    adapter.send_reaction = AsyncMock(return_value=True)
    return adapter


def _top_level(event_id, content, *, pubkey=HUMAN, p_tags=(), created_at=1000):
    tags = [["h", CHANNEL]] + [["p", pk] for pk in p_tags]
    return {"id": event_id, "pubkey": pubkey, "content": content,
            "created_at": created_at, "kind": 9, "tags": tags}


def _in_thread(event_id, content, *, pubkey=HUMAN, root=ROOT_EVT, parent=ROOT_EVT,
               p_tags=(), created_at=2000):
    tags = [["h", CHANNEL], ["e", root, "", "root"], ["e", parent, "", "reply"]]
    tags += [["p", pk] for pk in p_tags]
    return {"id": event_id, "pubkey": pubkey, "content": content,
            "created_at": created_at, "kind": 9, "tags": tags}


async def _feed(adapters, event):
    for adapter in adapters:
        await adapter._handle_event(CHANNEL, adapter._channel_state[CHANNEL], event)


def _pair(extra_chip=None, extra_buddy=None, relay=None):
    return (
        _make_agent(CHIP, "Chip", extra=extra_chip, relay=relay),
        _make_agent(BUDDY, "Buddy", extra=extra_buddy, relay=relay),
    )


# ── 1. Owner keeps the thread ─────────────────────────────────────────────


class TestOwnerFollowUp:

    @pytest.mark.asyncio
    async def test_root_mention_then_unmentioned_followup_dispatches_to_owner_only(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Chip status report?", created_at=1000))
        assert chip.handle_message.call_count == 1  # mentioned: dispatches
        assert buddy.handle_message.call_count == 0  # not mentioned: silent
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "any update on this?"))
        assert chip.handle_message.call_count == 2  # owner: un-mentioned follow-up dispatches
        assert buddy.handle_message.call_count == 0  # never the owner here: cross-talk avoided

    @pytest.mark.asyncio
    async def test_p_tag_address_establishes_owner_without_text(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "hey", p_tags=(BUDDY,), created_at=1000))
        assert buddy.handle_message.call_count == 1
        assert chip.handle_message.call_count == 0
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "what do you think?"))
        assert buddy.handle_message.call_count == 2
        assert chip.handle_message.call_count == 0


# ── 2. Handoff ────────────────────────────────────────────────────────────


class TestHandoff:

    @pytest.mark.asyncio
    async def test_explicit_mention_of_other_agent_hands_thread_over(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Chip status?", created_at=1000))
        await _feed((chip, buddy), _in_thread(HANDOFF_EVT, "@Buddy take over", created_at=2000))
        assert buddy.handle_message.call_count == 1  # Y responds to the handoff message
        assert chip.handle_message.call_count == 1  # X does NOT respond to it (not mentioned in it)
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "how's it going?", created_at=3000))
        assert buddy.handle_message.call_count == 2  # new owner hears un-mentioned follow-ups
        assert chip.handle_message.call_count == 1  # previous owner stays silent


# ── 3. Multi-address ──────────────────────────────────────────────────────


class TestMultiAddress:

    @pytest.mark.asyncio
    async def test_both_mentioned_dispatches_to_both(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Chip and @Buddy weigh in", created_at=1000))
        assert chip.handle_message.call_count == 1
        assert buddy.handle_message.call_count == 1

    @pytest.mark.asyncio
    async def test_last_addressed_owns_followups(self):
        """p-tag order is the reliable sender ordering: the last tagged member owns follow-ups."""
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(
            ROOT_EVT, "@Chip and @Buddy weigh in", p_tags=(CHIP, BUDDY), created_at=1000,
        ))
        assert chip.handle_message.call_count == 1
        assert buddy.handle_message.call_count == 1
        assert chip._thread_owners[ROOT_EVT] == BUDDY
        assert buddy._thread_owners[ROOT_EVT] == BUDDY
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "and now?", created_at=2000))
        assert buddy.handle_message.call_count == 2
        assert chip.handle_message.call_count == 1


# ── 4. No owner, no dispatch ──────────────────────────────────────────────


class TestNoOwner:

    @pytest.mark.asyncio
    async def test_unmentioned_thread_without_owner_dispatches_to_nobody(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "hello everyone", created_at=1000))
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "random thought", created_at=2000))
        assert chip.handle_message.call_count == 0
        assert buddy.handle_message.call_count == 0
        assert not chip._thread_owners and not buddy._thread_owners

    @pytest.mark.asyncio
    async def test_posting_in_a_thread_no_longer_joins_it(self):
        """Regression guard for the old ``_joined_threads`` behavior: merely posting into a
        thread (its self-echo) does not make an identity the owner of it."""
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Buddy help", created_at=1000))
        # Chip posts into the thread; the self-echo must not hand Chip ownership.
        await _feed((chip, buddy), _in_thread("chip-reply", "here to help", pubkey=CHIP, created_at=1500))
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "still there?", created_at=2000))
        assert buddy.handle_message.call_count == 2
        assert chip.handle_message.call_count == 0


# ── 5. thread_require_mention regression guard ────────────────────────────


class TestThreadRequireMention:

    @pytest.mark.asyncio
    async def test_ownership_follow_requires_fresh_mention_when_enabled(self):
        chip, buddy = _pair(extra_chip={"thread_require_mention": True},
                            extra_buddy={"thread_require_mention": True})
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Chip hi", created_at=1000))
        assert chip.handle_message.call_count == 1
        await _feed((chip, buddy), _in_thread(FOLLOW_EVT, "un-mentioned follow-up"))
        assert chip.handle_message.call_count == 1  # ownership follow disabled
        assert buddy.handle_message.call_count == 0
        await _feed((chip, buddy), _in_thread(HANDOFF_EVT, "@Chip again", created_at=3000))
        assert chip.handle_message.call_count == 2  # a fresh mention still dispatches


# ── 6. DM + reply-to-own unchanged ────────────────────────────────────────


class TestUnchangedPaths:

    @pytest.mark.asyncio
    async def test_dm_always_dispatches(self):
        chip, _ = _pair()
        chip._channel_state[CHANNEL]["chat_type"] = "dm"
        await _feed((chip,), _top_level(ROOT_EVT, "no mention needed", created_at=1000))
        assert chip.handle_message.call_count == 1

    @pytest.mark.asyncio
    async def test_reply_to_own_message_still_dispatches_without_mention(self):
        chip, buddy = _pair()
        await _feed((chip, buddy), _top_level(ROOT_EVT, "@Chip help", created_at=1000))
        # Chip answers; both identities know the reply parent was authored by Chip.
        chip._remember_event_meta(CHANNEL, "chip-reply", CHIP, "on it")
        buddy._remember_event_meta(CHANNEL, "chip-reply", CHIP, "on it")
        reply = _in_thread(FOLLOW_EVT, "thanks, more?", parent="chip-reply", created_at=3000)
        await _feed((chip, buddy), reply)
        assert chip.handle_message.call_count == 2  # reply-to-own counts as addressed
        assert buddy.handle_message.call_count == 0
        # …and ownership follows the reply (Chip was the addressee of the exchange).
        await _feed((chip, buddy), _in_thread("next", "anything else?", created_at=4000))
        assert chip.handle_message.call_count == 3
        assert buddy.handle_message.call_count == 0


# ── 7. Restart survival ───────────────────────────────────────────────────


class TestRestartSurvival:

    @pytest.mark.asyncio
    async def test_ownership_survives_restart_via_cursor_persistence(self, monkeypatch, tmp_path):
        import hermes_constants

        chip, _ = _pair()
        await _feed((chip,), _top_level(ROOT_EVT, "@Chip hi", created_at=1000))
        assert chip._thread_owners[ROOT_EVT] == CHIP
        # Persist exactly what the running adapter would write on its cursor save.
        payload = chip._cursor_payload()
        cursor_path = tmp_path / "buzz" / "channel-cursors.json"
        cursor_path.parent.mkdir(parents=True)
        cursor_path.write_text(json.dumps(payload), encoding="utf-8")
        monkeypatch.setattr(hermes_constants, "get_hermes_home", lambda: tmp_path)
        # A restart: fresh identity state, cursors (incl. ownership) restored from disk.
        fresh = _make_agent(CHIP, "Chip")
        fresh._load_cursors()
        assert fresh._thread_owners.get(ROOT_EVT) == CHIP
        fresh._restore_channel_state(CHANNEL, "group")
        await _feed((fresh,), _in_thread(FOLLOW_EVT, "un-mentioned follow-up after restart"))
        assert fresh.handle_message.call_count == 1  # ownership survived the restart

    @pytest.mark.asyncio
    async def test_ownership_reseeded_from_channel_history(self):
        """No cursor file: startup history re-seed re-learns the latest explicit address per thread."""
        history = [
            _top_level(ROOT_EVT, "@Chip hi", created_at=1000),
            _in_thread(HANDOFF_EVT, "@Buddy take over", created_at=2000),
        ]
        buddy = _make_agent(BUDDY, "Buddy", relay=_FakeRelay(history=history))
        await buddy._seed_channel(CHANNEL, "group")
        assert buddy._thread_owners.get(ROOT_EVT) == BUDDY  # latest address wins, chronologically
        await _feed((buddy,), _in_thread(FOLLOW_EVT, "un-mentioned follow-up", created_at=3000))
        assert buddy.handle_message.call_count == 1

    @pytest.mark.asyncio
    async def test_legacy_cursor_file_without_thread_owners_is_ignored(self, monkeypatch, tmp_path):
        """An old cursor file (joined_threads era) loads cleanly and simply carries no ownership."""
        import hermes_constants

        stale = {"identity": CHIP, "relay": RELAY, "channels": {}, "joined_threads": [ROOT_EVT]}
        cursor_path = tmp_path / "buzz" / "channel-cursors.json"
        cursor_path.parent.mkdir(parents=True)
        cursor_path.write_text(json.dumps(stale), encoding="utf-8")
        monkeypatch.setattr(hermes_constants, "get_hermes_home", lambda: tmp_path)
        chip = _make_agent(CHIP, "Chip")
        chip._load_cursors()
        assert not chip._thread_owners