import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Annotated, Any

import anyio
import httpx
import pytest
from fastapi import Depends, FastAPI, Request

pytestmark = pytest.mark.anyio


@dataclass
class RecordingSession:
    sid: int
    request_id: str
    audit_writes: int = 0


class RecordingPool:
    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.semaphore = anyio.Semaphore(limit)
        self.created = 0
        self.closed = 0
        self.active = 0
        self.peak = 0
        self.events: list[tuple[str, str, int, float]] = []

    async def acquire(self, request_id: str) -> RecordingSession:
        await self.semaphore.acquire()
        self.created += 1
        session = RecordingSession(sid=self.created, request_id=request_id)
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.events.append(("create", request_id, session.sid, time.perf_counter()))
        return session

    def release(self, session: RecordingSession) -> None:
        self.closed += 1
        self.active -= 1
        self.events.append(
            ("close", session.request_id, session.sid, time.perf_counter())
        )
        self.semaphore.release()


async def _run_export_case(*, use_override: bool) -> RecordingPool:
    requests_count = 120
    concurrency = 24
    pool = RecordingPool(limit=8)
    audit_rows: list[tuple[str, int]] = []
    app = FastAPI()

    async def get_session(request: Request) -> AsyncIterator[RecordingSession]:
        session = await pool.acquire(request.headers["x-request-id"])
        try:
            yield session
        finally:
            pool.release(session)

    async def replacement_get_session(
        request: Request,
    ) -> AsyncIterator[RecordingSession]:
        session = await pool.acquire(request.headers["x-request-id"])
        try:
            yield session
        finally:
            pool.release(session)

    async def check_permission(
        session: Annotated[RecordingSession, Depends(get_session)],
    ) -> dict[str, int]:
        return {"session_id": session.sid}

    async def write_audit(
        session: Annotated[RecordingSession, Depends(get_session)],
    ) -> dict[str, int]:
        session.audit_writes += 1
        audit_rows.append((session.request_id, session.sid))
        return {"session_id": session.sid}

    @app.get("/export")
    async def export(
        request: Request,
        permission: Annotated[dict[str, int], Depends(check_permission)],
        audit: Annotated[dict[str, int], Depends(write_audit)],
    ) -> dict[str, Any]:
        request_id = request.headers["x-request-id"]
        return {
            "request_id": request_id,
            "permission_session": permission["session_id"],
            "audit_session": audit["session_id"],
            "same_session": permission["session_id"] == audit["session_id"],
            "export_count": 5,
        }

    if use_override:
        app.dependency_overrides[get_session] = replacement_get_session

    results: list[tuple[str, int, dict[str, Any]]] = []
    request_semaphore = anyio.Semaphore(concurrency)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:

        async def send(index: int) -> None:
            request_id = f"{'override' if use_override else 'direct'}-{index:04d}"
            async with request_semaphore:
                response = await client.get(
                    "/export", headers={"x-request-id": request_id}
                )
                results.append((request_id, response.status_code, response.json()))

        async with anyio.create_task_group() as task_group:
            for index in range(requests_count):
                task_group.start_soon(send, index)

    assert len(results) == requests_count
    for request_id, status_code, data in results:
        assert status_code == 200, data
        assert data["request_id"] == request_id
        assert data["same_session"] is True
        assert data["permission_session"] == data["audit_session"]

    audit_by_request = dict(audit_rows)
    assert len(audit_by_request) == requests_count
    for request_id, _status_code, data in results:
        assert audit_by_request[request_id] == data["audit_session"]

    by_request: dict[str, dict[str, list[int]]] = {}
    for event, request_id, sid, _timestamp in pool.events:
        bucket = by_request.setdefault(request_id, {"create": [], "close": []})
        bucket[event].append(sid)

    assert set(by_request) == {
        f"{'override' if use_override else 'direct'}-{index:04d}"
        for index in range(requests_count)
    }
    for buckets in by_request.values():
        assert buckets["create"] == buckets["close"]
        assert len(buckets["create"]) == 1

    assert pool.created == requests_count
    assert pool.closed == requests_count
    assert pool.active == 0
    assert pool.peak <= pool.limit
    return pool


@pytest.mark.parametrize("use_override", [False, True])
async def test_export_uses_one_session_and_closes_it_for_every_request(
    use_override: bool,
) -> None:
    await _run_export_case(use_override=use_override)
