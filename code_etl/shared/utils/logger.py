"""Logger chuẩn của repo: một định dạng, ra stdout (Airflow/Spark thu log từ stdout)."""
from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime


def get_logger(name: str = "code_etl") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def event(logger: logging.Logger, service: str, stage: str, **fields) -> None:
    """Structured job lifecycle companion to the existing human-readable logs."""
    fields.setdefault("error_class", None)
    logger.info("MP_EVENT %s", json.dumps(dict(
        timestamp=datetime.now(UTC).isoformat(), service=service, stage=stage, **fields
    ), default=str))
