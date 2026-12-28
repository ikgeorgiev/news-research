from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from sqlalchemy.orm import Session

from app.config import get_settings
from app.database import get_db
from app.scheduler import get_scheduler
from app.schemas import SourceProblem, SourceStatusResponse
from app.source_health import source_problems

status_router = APIRouter(tags=["status"])


@status_router.get("/sources/status", response_model=SourceStatusResponse)
def source_status(request: Request, db: Session = Depends(get_db)):
    """Sources that need attention. An empty list means that all of them are delivering."""
    scheduler = get_scheduler()
    workers = {
        name: getattr(request.app.state, key, None)
        for name, key in (("FinancialContent", "financialcontent_worker"), ("MarketMinute", "marketminute_worker"))
    }
    problems = source_problems(
        db,
        get_settings(),
        scheduler=scheduler.snapshot() if scheduler is not None else None,
        listings={name: worker.snapshot() for name, worker in workers.items() if worker is not None},
    )
    return SourceStatusResponse(
        problems=[SourceProblem(source=source, problem=problem) for source, problem in problems.items()]
    )
