import json
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid4, uuid5

from starlette.datastructures import Headers, MutableHeaders

from settings import LOGS_DIR

trace_id = ContextVar("trace_id", default=None)
logger = logging.getLogger(__name__)


def valid_trace_id(value):
    return isinstance(value, str) and re.fullmatch(r"[!-~]{1,128}", value) is not None


@contextmanager
def trace_context(value):
    token = trace_id.set(value)
    try:
        yield
    finally:
        trace_id.reset(token)


def trace_headers():
    return [("trace_id", trace_id.get().encode("ascii"))] if trace_id.get() else []


def message_trace_id(msg):
    for name, value in getattr(msg, "headers", None) or []:
        if name == "trace_id" and isinstance(value, bytes):
            value = value.decode("ascii", errors="replace")
            if valid_trace_id(value):
                return value
    # Старые сообщения в Kafka могли быть отправлены до добавления заголовка.
    coordinates = (getattr(msg, "topic", None), getattr(msg, "partition", None), getattr(msg, "offset", None))
    return str(uuid5(NAMESPACE_URL, repr(coordinates)))


class JsonFormatter(logging.Formatter):
    def __init__(self, process):
        super().__init__()
        self.process = process

    def format(self, record):
        request_id = trace_id.get()
        if request_id is None and record.exc_info:
            request_id = getattr(record.exc_info[1], "_request_trace_id", None)
        data = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "process": self.process,
            "logger": record.name,
            "trace_id": request_id,
            "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging(process):
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    formatter = JsonFormatter(process)
    file = logging.FileHandler(LOGS_DIR / f"{process}.jsonl", encoding="utf-8")
    console = logging.StreamHandler()
    # При нагрузочном тесте не выводим тысячи строк API в терминал.
    if process == "api":
        console.addFilter(lambda record: record.name != __name__ or record.levelno >= logging.WARNING)
    for handler in (file, console):
        handler.setFormatter(formatter)
    logging.basicConfig(level=logging.INFO, handlers=[file, console], force=True)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "fastapi", "fastapi_cli"):
        log = logging.getLogger(name)
        log.handlers.clear()
        log.propagate = True


class TraceMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        value = Headers(scope=scope).get("x-request-id")
        if not valid_trace_id(value):
            value = str(uuid4())
        scope.setdefault("state", {})["trace_id"] = value
        status = 500

        async def traced_send(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Request-ID"] = value
            await send(message)

        with trace_context(value):
            try:
                await self.app(scope, receive, traced_send)
            except Exception as exc:
                # Uvicorn пишет исключение уже после выхода из trace_context.
                exc._request_trace_id = value
                raise
            finally:
                if scope["path"] not in {"/metrics", "/health/live", "/health/ready"}:
                    logger.info("%s %s -> %s", scope["method"], scope["path"], status)
