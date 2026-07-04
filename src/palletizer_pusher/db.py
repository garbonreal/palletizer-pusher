"""MongoDB connection and eligible-tag helpers."""

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pymongo

from palletizer_pusher.config import config


class MongoDBConnection:
    """Handles all MongoDB Operations"""

    def __init__(self):
        self.client = pymongo.AsyncMongoClient(
            config.mongodb.host,
            config.mongodb.port,
            username=config.mongodb.username,
            password=config.mongodb.password,
            authSource=config.mongodb.database,
        )
        self.db = self.client.get_database(config.mongodb.database)
        self.entities = self.db.get_collection(
            config.mongodb.entities_collection
        )
        self.product_history = self.db.get_collection(
            config.mongodb.product_history_collection
        )


mongodb = MongoDBConnection()


def normalize_datetime(value: Any) -> Optional[datetime]:
    """
    Normalize a datetime value to UTC timezone.
    """
    if not isinstance(value, datetime):
        return None

    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc)


def is_eligible_product_history(
    document: dict[str, Any],
    cutoff: datetime,
    target_product_id: str,
) -> bool:
    """
    Determines if a product history document is eligible:
    - Must have the target product code.
    - Must have at least one "inpak_in_side" event within the cutoff window.
    - Must not have any "palletizer" events.
    """
    if (
        document.get("data", {}).get("product_code")
        != target_product_id
    ):
        return False

    events = document.get("events")
    if not isinstance(events, list):
        return False

    # Only pass when:
    # 1. has inpak_in_side or inpak_out_side
    # 2. inpak_in_side or inpak_out_side in time period
    # 3. no palletizer
    is_eligible = False
    for event in events:
        if not isinstance(event, dict):
            continue

        location = event.get("location")
        if location == "palletizer":
            return False

        if (
            location == "inpak_in_side" or
            location == "inpak_out_side"
        ):
            timestamp = normalize_datetime(event.get("timestamp"))
            if (timestamp and timestamp >= cutoff):
                is_eligible = True

    return is_eligible


async def refresh_eligible_tag_cache(
    target_product_id: str
) -> set[str]:
    """
    Refresh the cache of eligible tag IDs for a given product ID.
    """

    cutoff = datetime.now(timezone.utc) - timedelta(
        minutes=config.pusher.history_window_minutes
    )
    next_tag_ids: set[str] = set()

    cursor = mongodb.product_history.find(
        {"data.product_code": target_product_id}
    )

    async for document in cursor:
        tag_id = document.get("tag")
        if not isinstance(tag_id, str):
            continue

        if is_eligible_product_history(document, cutoff, target_product_id):
            next_tag_ids.add(tag_id)

    return next_tag_ids


async def append_palletizer_event(tag_id: str) -> int:
    """
    Update new palletizer event.
    """

    timestamp = datetime.now(timezone.utc)
    try:
        result = await mongodb.product_history.update_one(
            {
                "tag": tag_id,
                "events.location": {"$ne": "palletizer"},
            },
            {
                "$push": {
                    "events": {
                        "timestamp": timestamp,
                        "location": "palletizer",
                        "metadata": {
                            "station_name": (
                                config.pusher.palletizer_station_name
                            ),
                            "ip": config.pusher.palletizer_station_ip,
                        },
                    }
                },
                "$set": {"last_updated": timestamp},
            },
        )
    except (
        pymongo.errors.PyMongoError,
        asyncio.TimeoutError,
    ) as e:
        raise RuntimeError(
            f"Failed to append palletizer event for tag_id={tag_id}: {e}"
        ) from e
    except Exception as e:
        raise RuntimeError(
            f"Unexpected palletizer event error for tag_id={tag_id}: {e}"
        ) from e

    return result.modified_count
