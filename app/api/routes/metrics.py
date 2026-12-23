from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.metrics import render_operational_metrics
from app.db.session import get_db
from app.services.metrics_service import collect_operational_metrics

router = APIRouter(tags=["metrics"])


@router.get("/metrics")
def get_metrics(db: Annotated[Session, Depends(get_db)]) -> Response:
    current_time = datetime.now(UTC)

    try:
        snapshot = collect_operational_metrics(db=db, current_time=current_time)
    except SQLAlchemyError as exc:
        raise HTTPException(status_code=503, detail="Metrics unavailable") from exc

    content = render_operational_metrics(snapshot)

    return Response(content=content, media_type=CONTENT_TYPE_LATEST)
