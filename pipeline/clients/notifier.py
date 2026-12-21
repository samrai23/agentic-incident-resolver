"""Channel notifications: Slack or Discord incoming webhooks, or the log (the default).

Webhook URLs are credentials (whoever has one can post), so they never appear in logs or
error messages. Text from logs and the LLM is escaped: it can't mention people or channels.
"""

from __future__ import annotations

import logging
from typing import Any, Protocol

import httpx

from pipeline.clients._http import RetryPolicy, UpstreamError, send_with_retries
from pipeline.models import Notification
from pipeline.settings import Settings

log = logging.getLogger("pipeline.clients.notifier")


class Notifier(Protocol):
    channel: str

    def send(self, message: Notification) -> str:
        """Post the message; returns a short receipt, e.g. "slack"."""
        ...


def headline(n: Notification) -> str:
    return f"{n.inc_id or 'No INC'}: {n.pipeline} failed at {n.failed_step or 'unknown step'}"


def facts(n: Notification) -> list[tuple[str, str]]:
    return [
        ("Category", n.category),
        ("Confidence", f"{n.confidence:.0%}"),
        ("Path", n.path),
        ("Needs a human", "yes" if n.needs_human else "review the suggestion"),
    ]


def slack_escape(text: str) -> str:
    """Slack's three control characters; without them `<!channel>` is plain text."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _is_url(value: str) -> bool:
    return value.startswith(("https://", "http://"))


class ConsoleNotifier:
    """Writes the message to the structured log."""

    channel = "console"

    def send(self, message: Notification) -> str:
        log.info("incident notification", extra={"notification": message.model_dump()})
        return self.channel


class _WebhookNotifier:
    channel = ""

    def __init__(
        self,
        url: str,
        *,
        policy: RetryPolicy = RetryPolicy(),
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not url.startswith("https://"):
            raise ValueError(f"{self.channel} webhook URL must start with https://")
        self._url = url
        self._policy = policy
        self._http = httpx.Client(timeout=15.0, transport=transport)

    def body(self, n: Notification) -> dict[str, Any]:
        raise NotImplementedError

    def close(self) -> None:
        self._http.close()

    def send(self, message: Notification) -> str:
        request = self._http.build_request("POST", self._url, json=self.body(message))
        response = send_with_retries(self._http, request, system=self.channel, policy=self._policy)
        if response.status_code >= 300:
            raise UpstreamError(
                self.channel,
                f"webhook -> {response.status_code}: {response.text[:120]}",
                response.status_code,
            )
        return self.channel


class SlackWebhookNotifier(_WebhookNotifier):
    channel = "slack"

    def body(self, n: Notification) -> dict[str, Any]:
        links = "\n".join(
            f"• <{url}|{slack_escape(label)}>"
            if _is_url(url)
            else f"• {slack_escape(label)}: `{slack_escape(url)}`"
            for label, url in n.links.items()
        )
        title = slack_escape(headline(n))
        blocks: list[dict[str, Any]] = [
            {"type": "header", "text": {"type": "plain_text", "text": headline(n)[:150]}},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Suggested cause:* {slack_escape(n.root_cause)}",
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*{k}*\n{slack_escape(v)}"} for k, v in facts(n)
                ],
            },
        ]
        if links:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": links[:3000]}})
        blocks.append(
            {
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": f"AI suggestion. Run `{n.run_id}`"}],
            }
        )
        return {"text": title, "blocks": blocks}


class DiscordWebhookNotifier(_WebhookNotifier):
    channel = "discord"

    def body(self, n: Notification) -> dict[str, Any]:
        links = "\n".join(
            f"[{label}]({url})" if _is_url(url) else f"{label}: `{url}`"
            for label, url in n.links.items()
        )
        fields = [{"name": k, "value": v, "inline": True} for k, v in facts(n)]
        if links:
            fields.append({"name": "Links", "value": links[:1024], "inline": False})
        return {
            "embeds": [
                {
                    "title": headline(n)[:256],
                    "description": f"Suggested cause: {n.root_cause}"[:4096],
                    "fields": fields,
                    "footer": {"text": f"AI suggestion. Run {n.run_id}"},
                }
            ],
            "allowed_mentions": {"parse": []},  # no @everyone, whatever the text says
        }


class FakeNotifier:
    channel = "fake"

    def __init__(self, fail: bool = False) -> None:
        self.sent: list[Notification] = []
        self.fail = fail

    def send(self, message: Notification) -> str:
        if self.fail:
            raise UpstreamError(self.channel, "webhook -> 500", 500)
        self.sent.append(message)
        return self.channel


def notifier_from_settings(s: Settings) -> Notifier:
    if s.notifier == "slack":
        s.require("NOTIFIER=slack", "slack")
        return SlackWebhookNotifier(s.slack_webhook_url.get_secret_value())
    if s.notifier == "discord":
        s.require("NOTIFIER=discord", "discord")
        return DiscordWebhookNotifier(s.discord_webhook_url.get_secret_value())
    return ConsoleNotifier()
