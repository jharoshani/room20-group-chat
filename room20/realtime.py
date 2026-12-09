from __future__ import annotations

import asyncio
import os
import re
from typing import Any

import pusher
from fastapi import HTTPException

from .config import MAX_USERS, ROOM_PATTERN, logger
from .state import rooms


def make_pusher_client() -> pusher.Pusher | None:
    app_id = os.getenv("PUSHER_APP_ID")
    key = os.getenv("PUSHER_KEY")
    secret = os.getenv("PUSHER_SECRET")
    cluster = os.getenv("PUSHER_CLUSTER")
    if not all((app_id, key, secret, cluster)):
        return None
    return pusher.Pusher(
        app_id=app_id,
        key=key,
        secret=secret,
        cluster=cluster,
        ssl=True,
    )


pusher_client = make_pusher_client()


def pusher_ready() -> pusher.Pusher:
    if pusher_client is None:
        raise HTTPException(
            status_code=503,
            detail="Pusher is not configured. Set PUSHER_APP_ID, PUSHER_KEY, PUSHER_SECRET, and PUSHER_CLUSTER.",
        )
    return pusher_client


def channel_name(room_id: str) -> str:
    return f"presence-{room_id}"


async def publish(channel: str, event: str, data: dict[str, Any]) -> None:
    client = pusher_ready()
    try:
        result = await asyncio.to_thread(client.trigger, channel, event, data)
        if isinstance(result, dict) and result.get("status") not in (None, 200):
            raise RuntimeError(f"Pusher returned status {result.get('status')}")
    except Exception as exc:
        logger.exception("Pusher event publish failed (channel=%s, event=%s)", channel, event)
        raise HTTPException(status_code=502, detail="Real-time service could not accept this event. Please retry.") from exc


def roster_payload(room_id: str, room: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "roster",
        "room_id": room_id,
        "online": [
            {"user_id": user_id, "color": member["color"]}
            for user_id, member in room["active"].items()
        ],
        "offline": [
            {"user_id": user_id, "color": color}
            for user_id, color in room["offline"].items()
        ],
        "online_count": len(room["active"]),
        "max_users": MAX_USERS,
    }


async def publish_roster(room_id: str, room: dict[str, Any]) -> None:
    if pusher_client is None:
        logger.warning("Pusher is not configured; roster update skipped for %s", room_id)
        return
    try:
        await publish(channel_name(room_id), "roster", roster_payload(room_id, room))
    except HTTPException:
        logger.exception("Could not publish roster update for room %s", room_id)


def get_room_id_from_channel(value: str) -> str | None:
    if not value.startswith("presence-"):
        return None
    room_id = value[len("presence-") :]
    return room_id if ROOM_PATTERN.fullmatch(room_id) else None


def credentials_for_client() -> tuple[str | None, str | None]:
    if pusher_client is None:
        return None, None
    return os.getenv("PUSHER_KEY"), os.getenv("PUSHER_CLUSTER")


def validate_presence_request(
    room_id: str,
    requested_channel: str,
    user_id: str,
    socket_id: str,
) -> None:
    if (
        not ROOM_PATTERN.fullmatch(room_id)
        or requested_channel != channel_name(room_id)
        or not re.fullmatch(r"user-[a-z0-9]{4}@\d{3}", user_id)
        or not re.fullmatch(r"\d+\.\d+", socket_id)
    ):
        raise HTTPException(status_code=400, detail="Invalid Pusher subscription request.")


def room_for_webhook_channel(channel: str) -> tuple[str, dict[str, Any]] | None:
    room_id = get_room_id_from_channel(channel)
    if room_id is None:
        return None
    room = rooms.get(room_id)
    if room is None:
        return None
    return room_id, room
