import logging

import uvicorn

from observability.tracing import configure_logging
from settings import MODEL_MAX_CONCURRENCY, MODEL_QUEUE_TIMEOUT_S


def main():
    configure_logging("api")
    logging.getLogger(__name__).info(
        "API: model concurrency=%s, queue timeout=%s s",
        MODEL_MAX_CONCURRENCY, MODEL_QUEUE_TIMEOUT_S,
    )
    uvicorn.run("main:app", host="0.0.0.0", port=8000, log_config=None, access_log=False)


if __name__ == "__main__":
    main()
