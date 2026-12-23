from prometheus_client import CollectorRegistry, Gauge, generate_latest

from app.services.metrics_service import OperationalMetricsSnapshot


def render_operational_metrics(
    snapshot: OperationalMetricsSnapshot,
) -> bytes:
    registry = CollectorRegistry()

    pending_outbox_messages = Gauge(
        name="job_platform_pending_outbox_messages",
        documentation="Number of unpublished outbox messages, incl. scheduled messages",
        registry=registry,
    )

    pending_outbox_messages.set(snapshot.pending_outbox_messages)

    oldest_pending_outbox_age_seconds = Gauge(
        name="job_platform_oldest_pending_outbox_age_seconds",
        documentation="Age in seconds of the oldest unpublished outbox message",
        registry=registry,
    )

    oldest_pending_outbox_age_seconds.set(snapshot.oldest_pending_outbox_age_seconds)

    expired_running_jobs = Gauge(
        name="job_platform_expired_running_jobs",
        documentation="Number of running jobs whose execution leases have expired",
        registry=registry,
    )

    expired_running_jobs.set(snapshot.expired_running_jobs)

    content = generate_latest(registry)

    return content
