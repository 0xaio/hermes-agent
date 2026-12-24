"""A channel-level ``/approve`` on Buzz reaches the one thread waiting on the sender, and only that.

Buzz keys every thread root as its own session, so a ``/approve`` typed at channel level never
shares a session key with the thread whose approval is pending.
"""

import pytest

from approval import context as approval_context
from approval import gate
from approval.gateway_wait import _ApprovalEntry
from approval.schedule_card import SCHEDULE_PATTERN_KEY
from gateway.config import Platform
from gateway.platforms.event import MessageEvent
from gateway.session import SessionSource
from tests.gateway.test_approve_deny_commands import _clear_approval_state, _make_runner

CHAT = "ccc2bc1a-7a82-5a8f-8c4e-57a070cbe7cd"
USER = "a" * 64
OTHER_USER = "b" * 64


def _source(thread_id, user_id=USER):
    return SessionSource(
        platform=Platform("buzz"), user_id=user_id, chat_id=CHAT, user_name="tester",
        chat_type="group", thread_id=thread_id,
    )


def _event(text, *, thread_id, message_id, user_id=USER):
    return MessageEvent(text=text, source=_source(thread_id, user_id), message_id=message_id)


def _pend(runner, thread_id, command, requester=USER):
    """Queue one approval requested by *requester* in the session of *thread_id*."""
    entry = _ApprovalEntry({"command": command})
    entry.authority = approval_context.prompt_authority(requester_id=requester, requester_name="tester")
    key = runner._session_key_for_source(_source(thread_id, requester))
    gate._gateway_queues.setdefault(key, []).append(entry)
    return entry


@pytest.fixture
def runner():
    _clear_approval_state()
    yield _make_runner()
    _clear_approval_state()


@pytest.mark.asyncio
async def test_channel_level_approve_reaches_the_one_waiting_thread(runner):
    entry = _pend(runner, "root-a", "rm -rf build")
    await runner._handle_approve_command(_event("/approve", thread_id="top-1", message_id="top-1"))
    assert entry.event.is_set()
    assert entry.result == "once"


@pytest.mark.asyncio
async def test_approve_typed_in_another_thread_leaves_the_waiting_thread_alone(runner):
    entry = _pend(runner, "root-a", "rm -rf build")
    await runner._handle_approve_command(_event("/approve", thread_id="root-b", message_id="reply-9"))
    assert not entry.event.is_set()


@pytest.mark.asyncio
async def test_channel_level_approve_does_not_pick_between_two_waiting_threads(runner):
    first = _pend(runner, "root-a", "rm -rf build")
    second = _pend(runner, "root-b", "git push --force")
    await runner._handle_approve_command(_event("/approve", thread_id="top-1", message_id="top-1"))
    assert not first.event.is_set()
    assert not second.event.is_set()


@pytest.mark.asyncio
async def test_channel_level_approve_never_answers_another_users_approval(runner):
    entry = _pend(runner, "root-a", "rm -rf build", requester=OTHER_USER)
    await runner._handle_approve_command(_event("/approve", thread_id="top-1", message_id="top-1"))
    assert not entry.event.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["/approve", "/approve all"])
async def test_channel_level_approve_in_a_shared_queue_answers_only_the_senders_own(runner, command):
    """The waiting thread holds another member's older request too: neither form may settle it."""
    theirs = _pend(runner, "root-a", "rm -rf build", requester=OTHER_USER)
    mine = _pend(runner, "root-a", "git push --force")
    await runner._handle_approve_command(_event(command, thread_id="top-1", message_id="top-1"))
    assert not theirs.event.is_set()
    assert mine.result == "once"


@pytest.mark.asyncio
async def test_channel_level_approve_without_a_sender_matches_no_requesterless_approval(runner):
    entry = _pend(runner, "root-a", "rm -rf build", requester="")
    await runner._handle_approve_command(
        _event("/approve", thread_id="top-1", message_id="top-1", user_id=""))
    assert not entry.event.is_set()


@pytest.mark.asyncio
async def test_channel_level_approve_asks_when_a_command_and_a_job_suggestion_both_wait(runner):
    """The channel-level form follows the in-thread rule: it never guesses between two kinds of card."""
    command = _pend(runner, "root-a", "rm -rf build")
    suggestion = _pend(runner, "root-a", "")
    suggestion.data.update(kind="schedule", pattern_key=SCHEDULE_PATTERN_KEY)
    await runner._handle_approve_command(_event("/approve", thread_id="top-1", message_id="top-1"))
    assert not command.event.is_set()
    assert not suggestion.event.is_set()
    await runner._handle_approve_command(_event("/approve command", thread_id="top-1", message_id="top-1"))
    assert command.result == "once"
    assert not suggestion.event.is_set()
