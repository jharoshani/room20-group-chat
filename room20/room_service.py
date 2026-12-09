from __future__ import annotations

import asyncio
import hashlib
import secrets
import string
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException

from .config import (
    PALETTE,
    RESERVATION_SECONDS,
    ROOM_TTL_SECONDS,
    USER_ALPHABET,
)
from .state import (
    idempotent_messages,
    message_windows,
    rooms,
    state_lock,
    typing_last_sent,
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def room_state(room_id: str) -> dict[str, Any]:
    room = rooms.get(room_id)
    if room is None:
        raise HTTPException(status_code=404, detail="Group not found. Check the Room ID.")
    return room


def schedule_cleanup_locked(
    room_id: str,
    room: dict[str, Any],
    delay: float = ROOM_TTL_SECONDS,
) -> None:
    old_task = room.get("cleanup_task")
    if old_task is not None and not old_task.done():
        old_task.cancel()
    generation = room["generation"]
    room["cleanup_task"] = asyncio.create_task(
        cleanup_room_after_delay(room_id, generation, delay)
    )


async def cleanup_room_after_delay(room_id: str, generation: str, delay: float) -> None:
    try:
        await asyncio.sleep(delay)
        async with state_lock:
            room = rooms.get(room_id)
            if room is None or room["generation"] != generation:
                return
            prune_reservations(room)
            if room["active"]:
                return
            if room["reservations"]:
                next_expiry = min(
                    reservation["expires_at"]
                    for reservation in room["reservations"].values()
                )
                schedule_cleanup_locked(
                    room_id,
                    room,
                    max(0.05, next_expiry - time.monotonic()),
                )
                return
            del rooms[room_id]
            for key in [key for key in message_windows if key[0] == room_id]:
                message_windows.pop(key, None)
            for key in [key for key in typing_last_sent if key[0] == room_id]:
                typing_last_sent.pop(key, None)
            for key in [key for key in idempotent_messages if key[0] == room_id]:
                idempotent_messages.pop(key, None)
    except asyncio.CancelledError:
        raise


def prune_reservations(room: dict[str, Any]) -> None:
    now = time.monotonic()
    expired = [
        user_id
        for user_id, reservation in room["reservations"].items()
        if reservation["expires_at"] <= now
    ]
    for user_id in expired:
        room["reservations"].pop(user_id, None)


def user_color(color_key: str) -> str:
    digest = hashlib.sha256(color_key.encode("ascii")).digest()
    return PALETTE[int.from_bytes(digest[:4], "big") % len(PALETTE)]


def new_user_id(occupied: set[str]) -> str:
    for _ in range(100):
        suffix = "".join(secrets.choice(USER_ALPHABET) for _ in range(4))
        digits = "".join(secrets.choice(string.digits) for _ in range(3))
        candidate = f"user-{suffix}@{digits}"
        if candidate not in occupied:
            return candidate
    raise HTTPException(status_code=503, detail="Could not allocate a unique user ID. Please try again.")


def token_membership(room: dict[str, Any], user_id: str, token: str) -> dict[str, Any]:
    active = room["active"].get(user_id)
    if active and secrets.compare_digest(active["membership_token"], token):
        return active
    reservation = room["reservations"].get(user_id)
    if (
        reservation
        and reservation["expires_at"] > time.monotonic()
        and secrets.compare_digest(reservation["membership_token"], token)
    ):
        return reservation
    raise HTTPException(status_code=401, detail="Room session expired. Rejoin the group.")


def require_token(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="A valid room session is required.")
    token = authorization[7:].strip()
    if not token or len(token) > 128:
        raise HTTPException(status_code=401, detail="A valid room session is required.")
    return token
