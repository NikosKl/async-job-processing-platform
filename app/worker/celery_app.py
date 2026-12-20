from celery import Celery
from celery.signals import setup_logging

from app.core.config import settings
from app.core.logging import configure_logging

celery_app = Celery(
    "async_job_processing_platform",
    broker=settings.celery_broker_url,
)

celery_app.conf.update(
    task_ignore_result=True,
    task_serializer="json",
    accept_content=["json"],
    task_default_queue="jobs",
    worker_concurrency=2,
    worker_prefetch_multiplier=1,
    task_acks_late=True,
    task_reject_on_worker_lost=False,
    imports=("app.worker.tasks",),
    beat_schedule={
        "publish_outbox": {
            "task": "run_outbox_publisher_batch",
            "schedule": 10,
            "args": (),
            "options": {"queue": "jobs"},
        },
        "recover_expired_jobs": {
            "task": "run_expired_job_recovery_batch",
            "schedule": 60,
            "args": (),
            "options": {"queue": "jobs"},
        },
        "redispatch_stale_queued_jobs": {
            "task": "run_stale_queued_job_redispatch_batch",
            "schedule": 60,
            "args": (),
            "options": {"queue": "jobs"},
        },
    },
)


@setup_logging.connect
def configure_celery_logging(**kwargs) -> None:
    configure_logging()
