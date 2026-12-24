"""Buzz DM classification via the membership fallback (issue #68871).

A 1:1 conversation the user renamed (custom name/topic) misses every
existing DM path: `dms list` may return [], the name is not "DM", and the
p-tag latch also requires name=="DM". It then fails closed as "group"
forever — per-message session forking plus mention gating in what is
functionally a DM. Membership is authoritative: exactly {self, one
non-bot} is a 1:1 by construction, however the conversation is named.
"""

import json
from unittest.mock import AsyncMock

import pytest

from tests.gateway.test_buzz_adapter import (
    DM_CHANNEL,
    OTHER_PUBKEY,
    SELF_PUBKEY,
    _buzz_mod,
    _make_adapter,
    _ScriptedCli,
    _tagged_event,
    hex_to_npub,
)

RENAMED_CHANNEL = "c4b1526d-c556-473e-8333-8eb692db8cbd"
THIRD_PUBKEY = "d" * 64


def _member(pubkey, role="member"):
    return {"pubkey": pubkey, "role": role}


class TestDmClassificationByMembership:

    @pytest.fixture
    def adapter(self):
        a = _make_adapter()
        a._dispatched = []

        async def capture(**kwargs):
            a._dispatched.append(kwargs)

        a._dispatch_message = capture
        a._message_handler = AsyncMock()
        # The production shape: a renamed 2-person conversation — name is NOT "DM".
        a._channel_meta = {
            RENAMED_CHANNEL: {
                "channel_id": RENAMED_CHANNEL,
                "name": "chip-and-roxy",
                "description": "renamed 1:1",
            }
        }
        a._channel_names = {RENAMED_CHANNEL: "chip-and-roxy"}
        # Leaked in via channels list as group — the bug under test.
        a._channel_state[RENAMED_CHANNEL] = {"chat_type": "group", "last_ts": 0, "seen": {}}
        return a

    @staticmethod
    def _member_calls(cli):
        return [c for c in cli.calls if c[0][:2] == ["channels", "members"]]

    def _discover(self, adapter, cli):
        cli.script("dms", "list", [])
        cli.script("channels", "list", [adapter._channel_meta[RENAMED_CHANNEL]])
        adapter._run_cli = cli
        return cli

    @pytest.mark.asyncio
    async def test_two_member_membership_promotes_renamed_channel(self, adapter):
        """members = [self, human] -> chat_type becomes "dm"; own role is irrelevant."""
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [_member(SELF_PUBKEY, "bot"), _member(OTHER_PUBKEY)])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_promoted_chat_type_is_persisted(self, adapter, tmp_path, monkeypatch):
        """The flip lands in the cursor file exactly like the p-tag latch, so restarts keep it."""
        monkeypatch.setenv("HERMES_HOME", str(tmp_path))
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])

        await adapter._discover_dms(seed=False)
        adapter._save_cursors()

        saved = json.loads((tmp_path / "buzz" / "channel-cursors.json").read_text(encoding="utf-8"))
        assert saved["channels"][RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "members",
        [
            [_member(SELF_PUBKEY), _member(OTHER_PUBKEY), _member("d" * 64)],
            [_member(SELF_PUBKEY, "member"), _member(OTHER_PUBKEY, "bot")],
            [_member(SELF_PUBKEY), _member(OTHER_PUBKEY, "bot"), _member("d" * 64)],
            [_member(OTHER_PUBKEY), _member("d" * 64)],
            [_member(SELF_PUBKEY)],
            [],
        ],
        ids=[
            "three-members", "other-is-bot", "bot-and-third",
            "self-absent", "self-only", "empty",
        ],
    )
    async def test_non_solo_shapes_fail_closed_as_group(self, adapter, members):
        """Any shape other than exactly {self, one non-bot} stays "group"."""
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", members)

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"

    @pytest.mark.asyncio
    async def test_missing_role_defaults_to_member_and_promotes(self, adapter):
        """Rows without a role field behave like the CLI default (member), not bot."""
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [{"pubkey": SELF_PUBKEY}, {"pubkey": OTHER_PUBKEY}])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_npub_member_rows_normalize_to_hex(self, adapter):
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [
            _member(SELF_PUBKEY),
            _member(hex_to_npub(OTHER_PUBKEY)),
        ])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_failed_membership_query_fails_closed_and_never_requeries(self, adapter):
        """CLI error -> stays "group", no crash, and the verdict is cached: no re-query next sweep."""
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", "", code=1, stderr="relay error")

        await adapter._discover_dms(seed=False)
        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"
        assert len(self._member_calls(cli)) == 1

        # Next discovery sweep: cached verdict, no re-query.
        await adapter._discover_dms(seed=False)
        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"
        assert len(self._member_calls(cli)) == 1

    @pytest.mark.asyncio
    async def test_promotion_never_requeries_on_later_sweeps(self, adapter):
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])

        await adapter._discover_dms(seed=False)
        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"
        assert len(self._member_calls(cli)) == 1

    @pytest.mark.asyncio
    async def test_restored_dm_the_relay_confirms_never_requeries(self, adapter):
        """A restored dm the relay itself types as one sticks: no membership query, no flip-flop."""
        adapter._channel_meta[RENAMED_CHANNEL]["channel_type"] = "dm"
        adapter._channel_state[RENAMED_CHANNEL]["chat_type"] = "dm"
        cli = _ScriptedCli()
        self._discover(adapter, cli)

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"
        assert self._member_calls(cli) == []

    @pytest.mark.asyncio
    async def test_name_dm_fast_path_does_not_spend_a_membership_query(self):
        """No regression: the name=="DM" fast path still promotes without a membership query."""
        a = _make_adapter()
        cli = _ScriptedCli()
        cli.script("dms", "list", [])
        cli.script("channels", "list", [
            {"channel_id": DM_CHANNEL, "name": "DM", "description": ""},
        ])
        a._run_cli = cli

        await a._discover_dms(seed=False)

        assert a._channel_state[DM_CHANNEL]["chat_type"] == "dm"
        assert self._member_calls(cli) == []

    @pytest.mark.asyncio
    async def test_renamed_solo_chat_dispatches_unmentioned_after_classification(self, adapter):
        """The production symptom: unmentioned top-level messages in a renamed 1:1 must
        dispatch (no mention gate, no per-message session forking) once classified."""
        cli = _ScriptedCli()
        self._discover(adapter, cli)
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])
        cli.script("messages", "get", [_tagged_event("e1", RENAMED_CHANNEL, content="just chatting")])

        await adapter._discover_dms(seed=False)
        await adapter._poll_channel(RENAMED_CHANNEL)

        assert [d["message_id"] for d in adapter._dispatched] == ["e1"]
        assert adapter._dispatched[0]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_two_member_stream_channel_is_not_a_dm(self, adapter):
        """A real channel with only the agent and its creator in it (so far) stays a group: the
        relay's channel_type outranks the membership guess, and no membership query is spent."""
        adapter._channel_meta[RENAMED_CHANNEL]["channel_type"] = "stream"
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"
        assert self._member_calls(cli) == []

    @pytest.mark.asyncio
    async def test_dm_typed_conversation_still_promotes_by_membership(self, adapter):
        adapter._channel_meta[RENAMED_CHANNEL]["channel_type"] = "dm"
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_stream_channel_already_latched_as_dm_is_demoted(self, adapter):
        """A latch persisted before channel_type was consulted is undone on the next discovery."""
        adapter._channel_meta[RENAMED_CHANNEL]["channel_type"] = "stream"
        adapter._channel_state[RENAMED_CHANNEL]["chat_type"] = "dm"
        self._discover(adapter, _ScriptedCli())

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"

    @pytest.mark.asyncio
    async def test_restored_membership_dm_that_has_grown_is_demoted(self, adapter):
        """A dm guessed from membership and persisted is checked again after a restart."""
        adapter._channel_state[RENAMED_CHANNEL]["chat_type"] = "dm"
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY), _member(THIRD_PUBKEY)])

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"

    @pytest.mark.asyncio
    async def test_failed_recheck_keeps_a_restored_dm(self, adapter):
        """A relay error says nothing about membership, so it must not mute a working 1:1."""
        adapter._channel_state[RENAMED_CHANNEL]["chat_type"] = "dm"
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", "", code=1, stderr="relay error")

        await adapter._discover_dms(seed=False)

        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"

    @pytest.mark.asyncio
    async def test_failed_recheck_still_notices_a_third_author(self, adapter, monkeypatch):
        """Losing one membership read must not forget who the 1:1 was with."""
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])
        await adapter._discover_dms(seed=False)
        monkeypatch.setattr(_buzz_mod, "_MEMBERSHIP_DM_RECHECK_SECS", 0.0)
        adapter._member_role_cache.clear()
        cli.responses.clear()
        self._discover(adapter, cli)
        cli.script("channels", "members", "", code=1, stderr="relay error")
        await adapter._discover_dms(seed=False)
        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"
        cli.script("messages", "get", [
            {**_tagged_event("e2", RENAMED_CHANNEL, content="hi, I just joined"), "pubkey": THIRD_PUBKEY}])

        await adapter._poll_channel(RENAMED_CHANNEL)

        assert adapter._dispatched == []
        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"

    @pytest.mark.asyncio
    async def test_third_author_ends_a_membership_dm_before_dispatch(self, adapter):
        """Someone who joined after the check does not get DM treatment, and later sweeps keep the group."""
        cli = self._discover(adapter, _ScriptedCli())
        cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])
        await adapter._discover_dms(seed=False)
        cli.script("messages", "get", [
            _tagged_event("e1", RENAMED_CHANNEL, content="just chatting"),
            {**_tagged_event("e2", RENAMED_CHANNEL, content="hi, I just joined"), "pubkey": THIRD_PUBKEY},
        ])

        await adapter._poll_channel(RENAMED_CHANNEL)
        await adapter._discover_dms(seed=False)

        assert [d["message_id"] for d in adapter._dispatched] == ["e1"]
        assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "group"


@pytest.mark.asyncio
async def test_channel_dropped_mid_membership_check_does_not_abort_discovery():
    """The websocket read loop runs beside discovery and drops a relay-rejected channel from
    ``_channel_state`` (CLOSED). That can land while discovery awaits a membership query, and
    must not raise out of discovery or skip classifying the channels still watched."""
    adapter = _make_adapter()
    rejected = "0f0f0f0f-0000-4000-8000-000000000000"
    meta = {"channel_id": RENAMED_CHANNEL, "name": "chip-and-roxy", "description": "renamed 1:1"}
    adapter._channel_meta = {RENAMED_CHANNEL: meta}
    adapter._channel_state[RENAMED_CHANNEL] = {"chat_type": "group", "last_ts": 0, "seen": {}}
    adapter._channel_state[rejected] = {"chat_type": "group", "last_ts": 0, "seen": {}}
    cli = _ScriptedCli()
    cli.script("dms", "list", [])
    cli.script("channels", "list", [meta])
    cli.script("channels", "members", [_member(SELF_PUBKEY), _member(OTHER_PUBKEY)])

    async def run_cli(args, *, input_text=None):
        if args[:2] == ["channels", "members"]:
            adapter._channel_state.pop(rejected, None)  # the concurrent CLOSED handler
        return await cli(args, input_text=input_text)

    adapter._run_cli = run_cli
    await adapter._discover_dms(seed=False)

    assert adapter._channel_state[RENAMED_CHANNEL]["chat_type"] == "dm"
    assert rejected not in adapter._channel_state
