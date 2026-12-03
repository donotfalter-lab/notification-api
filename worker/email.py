"""Building and sending the email, through a deliberately unreliable "provider"."""

import asyncio
import random
import time
from email.charset import QP, Charset
from email.header import Header
from email.message import Message
from typing import Protocol

import aiosmtplib

from app.config import WorkerSettings
from worker.metrics import JOB_PHASE


class SimulatedProviderError(Exception):
    """Raised on purpose (SMTP_FAIL_RATE) so retries get exercised."""


class Sender(Protocol):
    async def __call__(self, *, to: str, subject: str, text: str) -> None: ...


def first_name(full_name: str) -> str:
    """First word of the customer's name; a friendly fallback if it's blank."""
    parts = full_name.split()
    return parts[0] if parts else "there"


def render_body(customer_name: str, body: str) -> str:
    return f"Hi {first_name(customer_name)},\n\n{body}\n"


_UTF8_QP = Charset("utf-8")
_UTF8_QP.body_encoding = QP  # readable in Mailpit's raw view, safe for any text


def build_message(*, sender: str, to: str, subject: str, text: str) -> bytes:
    """A plain-text UTF-8 email as bytes.

    Uses the email package's compat32 Message rather than EmailMessage: the default
    policy parses every header through the header registry, which made building the
    message about 8x more expensive (0.8 ms vs 0.1 ms) and ~20% of a worker's CPU.
    Non-ASCII subjects are RFC 2047 encoded."""
    message = Message()
    message["From"] = sender
    message["To"] = to
    message["Subject"] = subject if subject.isascii() else Header(subject, "utf-8")
    message["MIME-Version"] = "1.0"
    message.set_payload(text, _UTF8_QP)
    return message.as_bytes()


# A reused connection the server has closed in the meantime fails with one of these
# before anything was sent; reconnecting once is safe.
_STALE_CONNECTION = (aiosmtplib.SMTPServerDisconnected, ConnectionError)


class SmtpSender:
    """Sends via SMTP (Mailpit locally), with fake provider latency and failures.

    Keeps SMTP connections open and reuses them, one send per connection at a time,
    instead of connecting, greeting, EHLO-ing and QUIT-ing for every email. A
    connection that fails is closed and never reused; the error is raised so the
    worker retries the job exactly as before."""

    def __init__(self, settings: WorkerSettings, rng: random.Random | None = None):
        self.settings = settings
        self.rng = rng or random.Random()
        self._idle: list[aiosmtplib.SMTP] = []
        self.connections_opened = 0  # for tests and the profiler

    async def __call__(self, *, to: str, subject: str, text: str) -> None:
        s = self.settings
        started = time.perf_counter()
        if s.smtp_delay_ms:
            await asyncio.sleep(self.rng.uniform(0, s.smtp_delay_ms) / 1000)
        JOB_PHASE.labels("provider_delay").observe(time.perf_counter() - started)
        if self.rng.random() < s.smtp_fail_rate:
            raise SimulatedProviderError("simulated provider failure (SMTP_FAIL_RATE)")

        started = time.perf_counter()
        try:
            await self._send(to=to, subject=subject, text=text)
        finally:
            JOB_PHASE.labels("smtp").observe(time.perf_counter() - started)

    async def _send(self, *, to: str, subject: str, text: str) -> None:
        s = self.settings
        raw = build_message(sender=s.smtp_from, to=to, subject=subject, text=text)
        smtp = self._idle.pop() if self._idle else None
        try:
            if smtp is None:
                smtp = await self._connect()
                await smtp.sendmail(s.smtp_from, [to], raw)
            else:
                try:
                    await smtp.sendmail(s.smtp_from, [to], raw)
                except _STALE_CONNECTION:
                    self._discard(smtp)
                    smtp = await self._connect()
                    await smtp.sendmail(s.smtp_from, [to], raw)
        except BaseException:
            if smtp is not None:
                self._discard(smtp)
            raise
        self._idle.append(smtp)

    async def _connect(self) -> aiosmtplib.SMTP:
        s = self.settings
        smtp = aiosmtplib.SMTP(hostname=s.smtp_host, port=s.smtp_port, timeout=s.smtp_timeout_seconds)
        await smtp.connect()
        self.connections_opened += 1
        return smtp

    @staticmethod
    def _discard(smtp: aiosmtplib.SMTP) -> None:
        smtp.close()  # drop the socket; no QUIT, the connection may be broken

    async def aclose(self) -> None:
        """Say goodbye on every idle connection (worker shutdown)."""
        idle, self._idle = self._idle, []
        for smtp in idle:
            try:
                await smtp.quit()
            except Exception:
                smtp.close()
