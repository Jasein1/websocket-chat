"""Isolated API routes for the local UDP agent and its benchmark page."""

import os
import secrets
import threading
import time
import uuid
from copy import deepcopy
from typing import Dict, List, Literal, Optional

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

UDP_TEST_TARGET_HOST = os.environ.get("UDP_TEST_TARGET_HOST", "").strip()
UDP_TEST_AGENT_TOKEN = os.environ.get(
    "UDP_TEST_AGENT_TOKEN",
    os.environ.get("UDP_CHAT_AGENT_TOKEN", os.environ.get("UDP_CHAT_TOKEN", "")),
)
UDP_TEST_PORT = int(os.environ.get("UDP_PORT", "9992"))
UDP_TEST_COUNT = 100
UDP_TEST_INTERVAL_MS = 10
UDP_TEST_RETRIES = 2
UDP_TEST_ACK_TIMEOUT = 1.0
RUN_COOLDOWN_SECONDS = 60
QUEUED_AGENT_TIMEOUT_SECONDS = 30
RUN_AGENT_TIMEOUT_SECONDS = 180

router = APIRouter()
templates = Jinja2Templates(directory="templates")
_lock = threading.Lock()
_runs: Dict[str, dict] = {}
_last_run_created = 0.0


class AgentProgress(BaseModel):
    run_id: str
    status: Literal["running", "complete", "error"]
    sent: int = Field(default=0, ge=0, le=UDP_TEST_COUNT)
    attempts: int = Field(default=0, ge=0, le=UDP_TEST_COUNT * 3)
    acks: int = Field(default=0, ge=0, le=UDP_TEST_COUNT)
    ack_order: List[int] = Field(default_factory=list)
    rtts_ms: List[float] = Field(default_factory=list)
    rtt_min_ms: Optional[float] = None
    rtt_avg_ms: Optional[float] = None
    rtt_max_ms: Optional[float] = None
    error: Optional[str] = None


def _authorize_agent(token: Optional[str]) -> None:
    if not UDP_TEST_AGENT_TOKEN:
        raise HTTPException(status_code=503, detail="UDP web agent is not configured")
    if token is None or not secrets.compare_digest(token, UDP_TEST_AGENT_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid UDP agent token")


def _public_run(run: dict) -> dict:
    return {
        key: value
        for key, value in run.items()
        if key not in {"agent_token"}
    }


def _expire_stalled_runs(now: float) -> None:
    for run in _runs.values():
        if run["status"] == "queued" and now - run["created_at"] > QUEUED_AGENT_TIMEOUT_SECONDS:
            run.update(
                status="error",
                error="No local UDP agent claimed this benchmark within 30 seconds",
                updated_at=now,
            )
        elif run["status"] == "running" and now - run["updated_at"] > RUN_AGENT_TIMEOUT_SECONDS:
            run.update(
                status="error",
                error="The local UDP agent stopped reporting benchmark progress",
                updated_at=now,
            )


@router.get("/udp-test", response_class=HTMLResponse)
async def udp_test_page(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="udp_test.html",
        context={
            "target_host": UDP_TEST_TARGET_HOST,
            "target_port": UDP_TEST_PORT,
            "agent_configured": bool(UDP_TEST_TARGET_HOST and UDP_TEST_AGENT_TOKEN),
        },
    )


@router.post("/api/udp-test/runs")
async def create_udp_test_run():
    global _last_run_created
    if not UDP_TEST_TARGET_HOST or not UDP_TEST_AGENT_TOKEN:
        raise HTTPException(
            status_code=503,
            detail=(
                "Configure UDP_TEST_TARGET_HOST and UDP_TEST_AGENT_TOKEN on the "
                "web application before starting a test."
            ),
        )

    now = time.time()
    with _lock:
        _expire_stalled_runs(now)
        if any(run["status"] in {"queued", "running"} for run in _runs.values()):
            raise HTTPException(status_code=409, detail="A UDP test is already queued or running")
        wait_seconds = RUN_COOLDOWN_SECONDS - (now - _last_run_created)
        if wait_seconds > 0:
            raise HTTPException(
                status_code=429,
                detail=f"Wait {int(wait_seconds) + 1} seconds before starting another test",
            )
        run_id = str(uuid.uuid4())
        run = {
            "id": run_id,
            "status": "queued",
            "host": UDP_TEST_TARGET_HOST,
            "port": UDP_TEST_PORT,
            "count": UDP_TEST_COUNT,
            "interval_ms": UDP_TEST_INTERVAL_MS,
            "retries": UDP_TEST_RETRIES,
            "ack_timeout": UDP_TEST_ACK_TIMEOUT,
            "sent": 0,
            "attempts": 0,
            "acks": 0,
            "ack_order": [],
            "rtts_ms": [],
            "rtt_min_ms": None,
            "rtt_avg_ms": None,
            "rtt_max_ms": None,
            "error": None,
            "created_at": now,
            "updated_at": now,
        }
        _runs[run_id] = run
        _last_run_created = now
        return _public_run(run)


@router.get("/api/udp-test/runs/{run_id}")
async def get_udp_test_run(run_id: str):
    with _lock:
        _expire_stalled_runs(time.time())
        run = _runs.get(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="UDP test run not found")
        return _public_run(deepcopy(run))


@router.get("/api/udp-test/agent/next")
async def get_next_udp_test(
    x_udp_test_agent_token: Optional[str] = Header(default=None),
):
    _authorize_agent(x_udp_test_agent_token)
    with _lock:
        for run in _runs.values():
            if run["status"] == "queued":
                run["status"] = "running"
                run["updated_at"] = time.time()
                return {"run": _public_run(deepcopy(run))}
    return {"run": None}


@router.post("/api/udp-test/agent/report")
async def report_udp_test_progress(
    report: AgentProgress,
    x_udp_test_agent_token: Optional[str] = Header(default=None),
):
    _authorize_agent(x_udp_test_agent_token)
    if len(report.ack_order) > UDP_TEST_COUNT or len(report.rtts_ms) > UDP_TEST_COUNT:
        raise HTTPException(status_code=422, detail="Progress arrays exceed the run limit")
    if any(sequence < 1 or sequence > UDP_TEST_COUNT for sequence in report.ack_order):
        raise HTTPException(status_code=422, detail="ACK sequence is outside this run")

    with _lock:
        run = _runs.get(report.run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="UDP test run not found")
        if run["status"] not in {"queued", "running"}:
            raise HTTPException(status_code=409, detail="UDP test run is already finished")
        run.update(
            {
                "status": report.status,
                "sent": report.sent,
                "attempts": report.attempts,
                "acks": report.acks,
                "ack_order": report.ack_order,
                "rtts_ms": report.rtts_ms,
                "rtt_min_ms": report.rtt_min_ms,
                "rtt_avg_ms": report.rtt_avg_ms,
                "rtt_max_ms": report.rtt_max_ms,
                "error": report.error,
                "updated_at": time.time(),
            }
        )
        return _public_run(deepcopy(run))
