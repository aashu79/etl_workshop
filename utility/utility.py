# utility/utility.py
import logging
import os
from datetime import timedelta

def setup_logger(name, log_file, level=logging.INFO):
    """Set up a logger that logs to both console and file."""
    logger = logging.getLogger(name)
    logger.setLevel(level)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

    if not logger.handlers:
        # Console handler
        ch = logging.StreamHandler()
        ch.setFormatter(formatter)
        logger.addHandler(ch)

        # File handler
        fh = logging.FileHandler(log_file)
        fh.setFormatter(formatter)
        logger.addHandler(fh)

    return logger


def format_duration(seconds):
    """Convert seconds to HH:MM:SS string."""
    return str(timedelta(seconds=int(seconds)))