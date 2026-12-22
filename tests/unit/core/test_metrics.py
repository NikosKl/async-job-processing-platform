from prometheus_client.parser import text_string_to_metric_families

from app.core.metrics import render_operational_metrics
from app.services.metrics_service import OperationalMetricsSnapshot


def test_render_operational_metrics_exposes_snapshot():
    snapshot = OperationalMetricsSnapshot(
        pending_outbox_messages=3,
        oldest_pending_outbox_age_seconds=120.5,
        expired_running_jobs=2,
    )

    output = render_operational_metrics(snapshot)

    assert isinstance(output, bytes)

    families = {
        family.name: family
        for family in text_string_to_metric_families(output.decode("utf-8"))
    }

    expected_values = {
        "job_platform_pending_outbox_messages": 3.0,
        "job_platform_oldest_pending_outbox_age_seconds": 120.5,
        "job_platform_expired_running_jobs": 2.0,
    }

    assert set(families) == set(expected_values)

    for name, expected_value in expected_values.items():
        family = families[name]

        assert family.type == "gauge"
        assert family.documentation
        assert len(family.samples) == 1

        sample = family.samples[0]

        assert sample.name == name
        assert sample.labels == {}
        assert sample.value == expected_value


def test_render_operational_metrics_uses_fresh_values_each_time():
    first_snapshot = OperationalMetricsSnapshot(
        pending_outbox_messages=3,
        oldest_pending_outbox_age_seconds=120.5,
        expired_running_jobs=2,
    )
    second_snapshot = OperationalMetricsSnapshot(
        pending_outbox_messages=0,
        oldest_pending_outbox_age_seconds=0.0,
        expired_running_jobs=0,
    )

    first_output = render_operational_metrics(first_snapshot)
    second_output = render_operational_metrics(second_snapshot)

    def parse_values(output):
        return {
            sample.name: sample.value
            for family in text_string_to_metric_families(output.decode("utf-8"))
            for sample in family.samples
        }

    assert parse_values(first_output) == {
        "job_platform_pending_outbox_messages": 3.0,
        "job_platform_oldest_pending_outbox_age_seconds": 120.5,
        "job_platform_expired_running_jobs": 2.0,
    }

    assert parse_values(second_output) == {
        "job_platform_pending_outbox_messages": 0.0,
        "job_platform_oldest_pending_outbox_age_seconds": 0.0,
        "job_platform_expired_running_jobs": 0.0,
    }
