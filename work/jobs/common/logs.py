"""Shared logging helper: every job logs to the console and to work/logs/<job>.log.

Usage:
    from common.logs import get_logger, step
    log = get_logger("profile_inventory")
    with step(log, "scan footers") as s:
        ...
        s["rows"] = n          # optional: reported on the end line
"""

import logging
import time
from contextlib import contextmanager
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parents[2] / "logs"   # work/logs
FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def get_logger(job_name: str) -> logging.Logger:
    """Return a logger writing to the console and work/logs/<job_name>.log."""
    logger = logging.getLogger(job_name)
    if logger.handlers:                       # already configured in this process
        return logger
    logger.setLevel(logging.INFO)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    for handler in (logging.StreamHandler(), logging.FileHandler(LOG_DIR / f"{job_name}.log")):
        handler.setFormatter(logging.Formatter(FORMAT))
        logger.addHandler(handler)
    return logger


@contextmanager
def step(logger: logging.Logger, name: str):
    """Log start, end, duration, outcome and any counts the caller records."""
    info: dict = {}
    start = time.perf_counter()
    logger.info("START %s", name)
    try:
        yield info
    except Exception:
        logger.exception("FAIL %s after %.1fs", name, time.perf_counter() - start)
        raise
    extra = " ".join(f"{k}={v}" for k, v in info.items())
    logger.info("END %s ok in %.1fs %s", name, time.perf_counter() - start, extra)
