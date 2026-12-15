"""One timing log line per bulk push request (#1045).

A timer inside the handler would miss most of what FastAPI does first: reading and
parsing the body, waiting for a database connection, authorizing, and validating every
item. So the clock starts in ``PushTimingRoute``, before any of that, and each ``mark``
charges *all* the time since the previous mark to one phase. The phases therefore add up
to ``duration_s``, and time nobody thought to measure lands in a neighbouring phase
instead of disappearing.

What each field covers:

- ``body_read_s``: receiving the body from nginx.
- ``json_parse_s``: ``json.loads``.
- ``db_connect_s``: waiting for a pooled connection, including the pre-ping (and the
  token decode, well under a millisecond).
- ``auth_s``: the user, assessment and authorization queries.
- ``validation_s``: Pydantic validation of the items.
- ``row_build_s``, ``insert_s``, ``commit_s``: the handler's own work.
- ``response_s``: building the response after the commit.
- ``insert_cpu_s``, ``cpu_s``: CPU time used by this worker's event-loop thread during
  the insert and during the whole request. Other requests on the same worker run on that
  thread too, so under load these include their work: read them as "how busy the worker
  was", not as this request's own cost.

Not covered: sending the response, and anything before the app is called. The
``middleware`` logger's line for the same request includes the former. The latter (nginx,
or a worker too busy to pick the request up) only shows as a gap against the client's or
nginx's own timing.

Only successful pushes are logged. The middleware logs a line for every request, including
the ones that fail.
"""

import socket
import time
from contextvars import ContextVar
from typing import Optional

from fastapi import Depends, Request
from fastapi.routing import APIRoute
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession

from database.dependencies import get_db
from utils.logging_config import setup_logger

logger = setup_logger(__name__, container_id=socket.gethostname())

_PHASES = (
    "body_read",
    "json_parse",
    "db_connect",
    "auth",
    "validation",
    "row_build",
    "insert",
    "commit",
    "response",
)


class _PushTimer:
    def __init__(self):
        self.row_count: Optional[int] = None
        self.wall = dict.fromkeys(_PHASES, 0.0)
        self.cpu = dict.fromkeys(_PHASES, 0.0)
        self.start = self._last_wall = time.perf_counter()
        self._last_cpu = time.thread_time()

    @property
    def elapsed(self) -> float:
        """Seconds from the start to the latest mark."""
        return self._last_wall - self.start

    def mark(self, phase: str) -> None:
        wall, cpu = time.perf_counter(), time.thread_time()
        self.wall[phase] += wall - self._last_wall
        self.cpu[phase] += cpu - self._last_cpu
        self._last_wall, self._last_cpu = wall, cpu


_current_timer: ContextVar[Optional[_PushTimer]] = ContextVar(
    "push_timer", default=None
)


def mark(phase: str, row_count: Optional[int] = None) -> None:
    """Charge the time since the previous mark to ``phase``.

    Passing ``row_count`` is what makes the request count as a bulk push and get logged.
    Does nothing outside a ``PushTimingRoute`` POST, so shared helpers can call it.
    """
    timer = _current_timer.get()
    if timer is None:
        return
    timer.mark(phase)
    if row_count is not None:
        timer.row_count = row_count


async def time_db_connect(db: AsyncSession = Depends(get_db)) -> None:
    """Mark ``db_connect`` when the request's session gets its connection.

    List it in the route decorator's ``dependencies`` so it runs before the first query.
    It only listens: opening the connection here instead would make a request with a bad
    token take one from the pool before being refused.
    """
    timer = _current_timer.get()
    if timer is not None:
        event.listen(
            db.sync_session,
            "after_begin",
            lambda *_: timer.mark("db_connect"),
            once=True,
        )


class _TimedRequest(Request):
    async def body(self) -> bytes:
        body = await super().body()
        mark("body_read")
        return body

    async def json(self):
        parsed = await super().json()
        mark("json_parse")
        return parsed


class PushTimingRoute(APIRoute):
    """Route class that times POST requests and logs the ones that were bulk pushes."""

    def get_route_handler(self):
        handler = super().get_route_handler()
        if "POST" not in self.methods:
            return handler

        async def timed_handler(request: Request):
            timer = _PushTimer()
            token = _current_timer.set(timer)
            try:
                response = await handler(
                    _TimedRequest(request.scope, request.receive, request._send)
                )
            finally:
                _current_timer.reset(token)
            if timer.row_count is not None:
                timer.mark("response")
                self._log(request, timer)
            return response

        return timed_handler

    def _log(self, request: Request, timer: _PushTimer) -> None:
        duration = round(timer.elapsed, 3)
        logger.info(
            f"{self.name} completed in {duration}s",
            extra={
                "method": "POST",
                "path": self.path,
                "endpoint": self.name,
                "assessment_id": int(request.path_params["assessment_id"]),
                "row_count": timer.row_count,
                "duration_s": duration,
                **{f"{phase}_s": round(s, 3) for phase, s in timer.wall.items()},
                "insert_cpu_s": round(timer.cpu["insert"], 3),
                "cpu_s": round(sum(timer.cpu.values()), 3),
            },
        )
