from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from sqlalchemy.orm import Session

from app.config import get_settings
from app.database import get_db
from app.scheduler import get_scheduler
from app.schemas import SourceProblem, SourceStatusResponse
from app.source_health import listing_snapshots, page_coverage, source_activity, source_problems

status_router = APIRouter(tags=["status"])


@status_router.get("/sources/status", response_model=SourceStatusResponse)
def source_status(request: Request, db: Session = Depends(get_db)):
    """Report live polling separately from historical full-page coverage."""
    scheduler = get_scheduler()
    scheduled = scheduler.snapshot() if scheduler is not None else None
    listings = listing_snapshots(request.app.state)
    problems = source_problems(db, get_settings(), scheduler=scheduled, listings=listings)
    return SourceStatusResponse(
        problems=[SourceProblem(source=source, problem=problem) for source, problem in problems.items()],
        sources=source_activity(scheduled, listings),
        coverage=page_coverage(db),
    )
