"""Structured stdout logging + a step timer that logs and re-raises failures."""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager


def get_logger(name: str = "payments_lakehouse", level: int = logging.INFO) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(level)
        logger.propagate = False
    return logger


@contextmanager
def log_step(logger: logging.Logger, step: str) -> Iterator[None]:
    start = time.perf_counter()
    logger.info("START %s", step)
    try:
        yield
    except Exception:
        logger.exception("FAILED %s after %.1fs", step, time.perf_counter() - start)
        raise
    logger.info("END %s (%.1fs)", step, time.perf_counter() - start)
