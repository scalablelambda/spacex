# Structured logging setup

from __future__ import annotations

import logging
import sys


def setup_logging(level: int = logging.INFO, name: str | None = None) -> logging.Logger:
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        root.addHandler(handler)
        root.setLevel(level)
    return logging.getLogger(name or "spacex")
