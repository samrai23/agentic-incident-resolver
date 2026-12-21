"""Build the publisher from settings. A misconfigured channel or tracker never stops the
step: it is reported in `skipped`, and the rest still runs."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Iterator

from pipeline.catalog import get_catalog
from pipeline.clients.notifier import ConsoleNotifier, Notifier, notifier_from_settings
from pipeline.clients.objectstore import ObjectStore, S3ObjectStore
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.clients.tickets import NoTicketSink, TicketSink, ticket_sink_from_settings
from pipeline.code.github_writer import writer_from_settings
from pipeline.publish.service import PublishConfig, Publisher
from pipeline.settings import Settings

log = logging.getLogger("pipeline.publish.factory")


@contextlib.contextmanager
def publisher_from_settings(
    s: Settings, archive_store: ObjectStore | None = None
) -> Iterator[tuple[Publisher, dict[str, str]]]:
    """(publisher, setup problems). Closes every client on exit."""
    problems: dict[str, str] = {}
    closers: list[object] = []
    store = archive_store or S3ObjectStore.from_settings(s, s.archive_bucket)

    writer = None
    try:
        writer = writer_from_settings(s)
    except Exception as exc:
        problems["pull_request"] = f"GitHub writer unavailable: {exc}"
    closers.append(writer)

    notifier: Notifier
    try:
        notifier = notifier_from_settings(s)
    except Exception as exc:
        problems["notify"] = f"{s.notifier} not configured ({exc}); logged instead"
        notifier = ConsoleNotifier()
    closers.append(notifier)

    tickets: TicketSink
    try:
        tickets = ticket_sink_from_settings(s, writer)
    except Exception as exc:
        problems["ticket"] = f"ticket system not configured: {exc}"
        tickets = NoTicketSink()
    closers.append(tickets)

    servicenow = None
    try:
        servicenow = HttpServiceNowClient.from_settings(s)
    except Exception as exc:
        problems["servicenow"] = f"ServiceNow client unavailable: {exc}"
    closers.append(servicenow)

    publisher = Publisher(
        archive_store=store,
        catalog=get_catalog(),
        notifier=notifier,
        tickets=tickets,
        servicenow=servicenow,
        writer=writer,
        config=PublishConfig(
            draft_pr_enabled=s.draft_pr_enabled,
            pr_confidence_threshold=s.pr_confidence_threshold,
            pr_max_lines=s.pr_max_lines,
        ),
    )
    try:
        yield publisher, problems
    finally:
        for c in closers:
            close = getattr(c, "close", None)
            if callable(close):
                with contextlib.suppress(Exception):
                    close()
