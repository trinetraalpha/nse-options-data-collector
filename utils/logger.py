"""
Daily IST logging with TimedRotatingFileHandler (logs/collector_YYYY-MM-DD.log) + console.
"""

import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
_setup_done = False


def _ist_converter(*args):
    secs = args[-1] if args and isinstance(args[-1], (int, float)) else time.time()
    return datetime.fromtimestamp(secs, tz=timezone.utc).astimezone(IST).timetuple()


def setup_logging(log_dir: str | None = None, process_name: str = "collector") -> None:
    """Configure root logger with console + daily IST rotating file logs."""
    global _setup_done
    if _setup_done:
        return

    if log_dir is None:
        log_dir = str(Path(__file__).resolve().parent.parent / "logs")
    os.makedirs(log_dir, exist_ok=True)

    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    fmt.converter = _ist_converter

    console = logging.StreamHandler(stream=sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(fmt)
    root.addHandler(console)

    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    log_path = os.path.join(log_dir, f"{process_name}_{today_str}.log")
    file_h = TimedRotatingFileHandler(
        log_path,
        when="midnight",
        interval=1,
        backupCount=30,
        encoding="utf-8",
    )
    file_h.setLevel(logging.DEBUG)
    file_h.setFormatter(fmt)
    root.addHandler(file_h)

    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)
    _setup_done = True


def get_logger(name: str) -> logging.Logger:
    """Return named logger after ensuring root setup."""
    if not _setup_done:
        setup_logging()
    return logging.getLogger(name)
