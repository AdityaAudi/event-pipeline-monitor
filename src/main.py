import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from src.alerter import Alerter
from src.collector import MetricsCollector
from src.config import get_settings
from src.models import Alert, PipelineMetrics

settings = get_settings()

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# in-memory state — fine for this use case
_latest: Optional[PipelineMetrics] = None
_alerts: list[Alert] = []
_collector: Optional[MetricsCollector] = None
_alerter: Optional[Alerter] = None


async def _poll():
    global _latest, _alerts
    logger.info("poll loop started (interval=%ds)", settings.poll_interval_seconds)
    while True:
        try:
            loop = asyncio.get_event_loop()
            metrics = await loop.run_in_executor(None, _collector.collect)
            _latest = metrics
            new_alerts = await loop.run_in_executor(None, _alerter.evaluate_and_alert, metrics)
            _alerts = (new_alerts + _alerts)[:50]
        except Exception as e:
            logger.error("poll failed: %s", e, exc_info=True)
        await asyncio.sleep(settings.poll_interval_seconds)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _collector, _alerter, _latest

    logger.info("starting up")
    _collector = MetricsCollector(settings)
    _alerter = Alerter(settings)

    try:
        _latest = _collector.collect()
    except Exception as e:
        logger.warning("initial collection failed: %s", e)

    task = asyncio.create_task(_poll())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="Event Pipeline Monitor",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "endpoint": settings.aws_endpoint_url or "real AWS",
        "region": settings.aws_default_region,
        "last_collection": _latest.collected_at.isoformat() if _latest else None,
        "ts": datetime.utcnow().isoformat(),
    }


@app.get("/metrics", response_model=PipelineMetrics)
async def get_metrics():
    if not _latest:
        raise HTTPException(503, "not ready yet")
    return _latest


@app.get("/metrics/summary")
async def get_summary():
    if not _latest:
        raise HTTPException(503, "not ready yet")
    m = _latest
    return {
        "overall_health": m.overall_health,
        "collected_at": m.collected_at.isoformat(),
        "queues": {
            "total": len(m.queues),
            "total_messages": m.total_queued_messages,
            "dlq_messages": m.total_dlq_messages,
        },
        "lambdas": {
            "total": len(m.lambdas),
            "total_invocations": sum(fn.invocations for fn in m.lambdas),
            "total_errors": sum(fn.errors for fn in m.lambdas),
            "any_throttling": any(fn.throttles > 0 for fn in m.lambdas),
        },
        "alarms": {
            "total": len(m.alarms),
            "active": len(m.active_alarms),
            "firing": [a.alarm_name for a in m.active_alarms],
        },
    }


@app.get("/metrics/queues")
async def get_queues():
    if not _latest:
        raise HTTPException(503, "not ready yet")
    return {
        "collected_at": _latest.collected_at.isoformat(),
        "total_queued": _latest.total_queued_messages,
        "total_dlq": _latest.total_dlq_messages,
        "queues": [q.model_dump() for q in _latest.queues],
    }


@app.get("/metrics/lambdas")
async def get_lambdas():
    if not _latest:
        raise HTTPException(503, "not ready yet")
    return {
        "collected_at": _latest.collected_at.isoformat(),
        "functions": [
            {**fn.model_dump(), "error_rate_pct": fn.error_rate_pct}
            for fn in _latest.lambdas
        ],
    }


@app.get("/metrics/alarms")
async def get_alarms():
    if not _latest:
        raise HTTPException(503, "not ready yet")
    return {
        "collected_at": _latest.collected_at.isoformat(),
        "total": len(_latest.alarms),
        "active": len(_latest.active_alarms),
        "alarms": [a.model_dump() for a in _latest.alarms],
    }


@app.get("/alerts")
async def get_alerts():
    return {"count": len(_alerts), "alerts": [a.model_dump() for a in _alerts]}


@app.post("/alerts/test")
async def test_alert():
    if not _alerter:
        raise HTTPException(503, "not ready yet")
    loop = asyncio.get_event_loop()
    alert = await loop.run_in_executor(None, _alerter.send_test_alert)
    return {"status": "sent", "alert": alert.model_dump()}


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    p = Path(__file__).parent.parent / "dashboard" / "index.html"
    if p.exists():
        return HTMLResponse(p.read_text())
    return HTMLResponse("<h1>Dashboard not found</h1><p>Check that dashboard/index.html exists.</p>")
