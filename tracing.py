import json
import logging
import re
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import uuid4

trace = ContextVar("trace_id", default=None)


def identify(raw=None):
    if raw and re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", raw):
        return raw
    return uuid4().hex


def record(component, action, **fields):
    print(
        json.dumps(
            dict(
                time=datetime.now(timezone.utc).isoformat(),
                trace_id=trace.get(),
                component=component,
                action=action,
                **fields,
            ),
            ensure_ascii=False,
        ),
        flush=True,
    )


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps(
            dict(
                time=datetime.now(timezone.utc).isoformat(),
                trace_id=trace.get(),
                component=record.name,
                level=record.levelname,
                message=record.getMessage(),
                error=self.formatException(record.exc_info)
                if record.exc_info
                else None,
            ),
            ensure_ascii=False,
        )


def setup():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(handlers=[handler], level=logging.INFO, force=True)
    for name in ["uvicorn", "uvicorn.access", "uvicorn.error"]:
        for h in logging.getLogger(name).handlers:
            h.setFormatter(JsonFormatter())


class TraceMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        tid = identify(headers.get(b"x-trace-id", b"").decode("latin1"))
        token = trace.set(tid)

        async def respond(message):
            if message["type"] == "http.response.start":
                message.setdefault("headers", []).append((b"x-trace-id", tid.encode()))
            await send(message)

        try:
            await self.app(scope, receive, respond)
        finally:
            trace.reset(token)
