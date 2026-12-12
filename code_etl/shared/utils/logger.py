"""Logger chuẩn của repo: một định dạng, ra stdout (Airflow/Spark thu log từ stdout)."""
from __future__ import annotations

import logging
import sys


def get_logger(name: str = "code_etl") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger
