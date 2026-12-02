"""Cheaper per-email work in the worker: message building, SMTP connection reuse,
the connection budget check and concurrency capped at the DB pool size."""

import asyncio
import email
from email import policy

import aiosmtplib
import pytest
from pydantic import ValidationError

from app.config import Settings, get_worker_settings
from worker import email as worker_email
from worker.email import SmtpSender, build_message
from tests.test_worker import RecordingSender, make_worker


# --- building the message ----------------------------------------------------------------


def _parse(raw: bytes):
    return email.message_from_bytes(raw, policy=policy.default)


def test_build_message_round_trips():
    msg = _parse(build_message(sender="n@example.com", to="ada@example.com", subject="Hello", text="Hi Ada,\n\nBody\n"))
    assert (msg["From"], msg["To"], msg["Subject"]) == ("n@example.com", "ada@example.com", "Hello")
    assert msg.get_content_type() == "text/plain" and msg.get_content_charset() == "utf-8"
    assert msg.get_content() == "Hi Ada,\n\nBody\n"


def test_build_message_encodes_non_ascii():
    raw = build_message(sender="n@example.com", to="z@example.com", subject="Grüße – ✓", text="Zoë says héllo ✓\n")
    assert raw.isascii()  # safe on any SMTP server
    msg = _parse(raw)
    assert msg["Subject"] == "Grüße – ✓"
    assert msg.get_content() == "Zoë says héllo ✓\n"


# --- SMTP connection reuse ---------------------------------------------------------------


class FakeSMTP:
    """Stands in for aiosmtplib.SMTP. `script` holds one action per sendmail call."""

    script: list = []
    opened: list["FakeSMTP"] = []

    def __init__(self, **kwargs):
        self.sent, self.closed, self.quit_called = [], False, False

    async def connect(self):
        FakeSMTP.opened.append(self)

    async def sendmail(self, sender, recipients, raw):
        await asyncio.sleep(0)  # a real send waits on the network; let other sends run
        action = FakeSMTP.script.pop(0) if FakeSMTP.script else None
        if isinstance(action, BaseException):
            raise action
        self.sent.append((sender, recipients, raw))

    def close(self):
        self.closed = True

    async def quit(self):
        self.quit_called = True


@pytest.fixture
def fake_smtp(monkeypatch):
    FakeSMTP.script, FakeSMTP.opened = [], []
    monkeypatch.setattr(worker_email.aiosmtplib, "SMTP", FakeSMTP)
    settings = get_worker_settings().model_copy(update={"smtp_delay_ms": 0, "smtp_fail_rate": 0})
    return SmtpSender(settings)


def _send(sender, to="a@example.com"):
    return sender(to=to, subject="s", text="t")


def test_connection_is_reused_across_emails(fake_smtp):
    async def go():
        for i in range(5):
            await _send(fake_smtp, f"u{i}@example.com")
        await fake_smtp.aclose()

    asyncio.run(go())
    assert len(FakeSMTP.opened) == 1 and len(FakeSMTP.opened[0].sent) == 5
    assert FakeSMTP.opened[0].quit_called  # said goodbye on shutdown


def test_concurrent_sends_each_get_their_own_connection(fake_smtp):
    async def go():
        await asyncio.gather(*(_send(fake_smtp) for _ in range(3)))
        await asyncio.gather(*(_send(fake_smtp) for _ in range(3)))  # reuses the same three

    asyncio.run(go())
    assert len(FakeSMTP.opened) == 3


def test_stale_reused_connection_reconnects_once_and_sends(fake_smtp):
    async def go():
        await _send(fake_smtp)
        FakeSMTP.script = [aiosmtplib.SMTPServerDisconnected("idle timeout")]
        await _send(fake_smtp)  # doesn't raise: reconnected

    asyncio.run(go())
    first, second = FakeSMTP.opened
    assert first.closed and len(first.sent) == 1
    assert len(second.sent) == 1


def test_send_failure_drops_the_connection_and_raises(fake_smtp):
    async def go():
        FakeSMTP.script = [aiosmtplib.SMTPRecipientRefused(550, "no such user", "a@example.com")]
        with pytest.raises(aiosmtplib.SMTPRecipientRefused):
            await _send(fake_smtp)  # the worker sees the error and schedules a retry
        await _send(fake_smtp)

    asyncio.run(go())
    broken, fresh = FakeSMTP.opened
    assert broken.closed and fresh.sent  # never reused after an error


def test_fresh_connection_failure_is_not_retried_inside_the_send(fake_smtp):
    async def go():
        FakeSMTP.script = [aiosmtplib.SMTPServerDisconnected("down")]
        with pytest.raises(aiosmtplib.SMTPServerDisconnected):
            await _send(fake_smtp)

    asyncio.run(go())
    assert len(FakeSMTP.opened) == 1  # only a *reused* connection gets one reconnect


# --- capacity -------------------------------------------------------------------------------


def test_worker_never_runs_more_jobs_than_db_connections(api):
    async def go(redis):
        return make_worker(api, redis, RecordingSender(), worker_concurrency=20, worker_db_pool_size=8).concurrency

    assert api.run(go) == 8


def test_connection_budget_is_checked_at_startup():
    ok = Settings(api_processes=4, db_pool_size=9, worker_replicas=6, worker_db_pool_size=8)
    assert ok.api_processes * ok.db_pool_size + ok.worker_replicas * ok.worker_db_pool_size == 84

    with pytest.raises(ValidationError, match="over budget"):
        Settings(api_processes=4, db_pool_size=12, worker_replicas=6, worker_db_pool_size=12)
