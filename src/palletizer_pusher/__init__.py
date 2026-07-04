"""Palletizer pusher service with an integrated real-time monitor."""

from palletizer_pusher.config import config
from palletizer_pusher.db import mongodb
import lucid_logger

__all__ = ["config", "mongodb"]
logger = lucid_logger.Logger(**config.logger.model_dump())

