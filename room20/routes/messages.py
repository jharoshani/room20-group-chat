from __future__ import annotations

import secrets
import time
import uuid
from collections import deque
from typing import Any

from fastapi import APIRouter, Header, HTTPException

from .. import realtime
from ..config import (
    MAX_OFFLINE_MEMBERS,
    MESSAGE_LIMIT,
    MESSAGE_WINDOW_MAX,
    MESSAGE_WINDOW_SECONDS,
    TYPING_INTERVAL_SECONDS,
)
from ..models import MessageRequest, TypingRequest
from ..realtime import publish_roster, roster_payload
from ..room_service import (
    now_iso,
    prune_reservations,
    require_token,
    room_state,
    schedule_cleanup_locked,
)
from ..state import idempotent_messages, message_windows, state_lock, typing_last_sent

router = APIRouter()


@router.get("/api/rooms/{room_id}/history")
async def room_history(
    room_id: str,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    token = require_token(authorization)
    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        matches = [
            room["active"].get(user_id) or room["reservations"].get(user_id)
            for user_id in set(room["active"]) | set(room["reservations"])
        ]
        if not any(member and secrets.compare_digest(member["membership_token"], token) for member in matches):
            raise HTTPException(status_code=401, detail="Room session expired. Rejoin the group.")
        return {
            "room_id": room_id,
            "history": list(room["history"]),
            **roster_payload(room_id, room),
        }


@router.post("/api/rooms/{room_id}/messages")
async def send_message(
    room_id: str,
    data: MessageRequest,
    authorization: str | None = Header(default=None),
    idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    token = require_token(authorization)
    clean_text = data.text.strip()
    if not clean_text:
        raise HTTPException(status_code=422, detail="Message cannot be empty.")
    if len(clean_text) > MESSAGE_LIMIT:
        raise HTTPException(status_code=422, detail=f"Message must be {MESSAGE_LIMIT} characters or fewer.")
    if not idempotency_key or len(idempotency_key) > 64:
        raise HTTPException(status_code=400, detail="A valid X-Idempotency-Key is required.")
    if not realtime.pusher_client:
        realtime.pusher_ready()

    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        member_id, member = next(
            (
                (user_id, room["active"].get(user_id) or room["reservations"].get(user_id))
                for user_id in set(room["active"]) | set(room["reservations"])
                if (room["active"].get(user_id) or room["reservations"].get(user_id))
                and secrets.compare_digest(
                    (room["active"].get(user_id) or room["reservations"].get(user_id))["membership_token"],
                    token,
                )
            ),
            (None, None),
        )
        if member_id is None or member is None:
            raise HTTPException(status_code=401, detail="Room session expired. Rejoin the group.")

        idem_key = (room_id, member_id, idempotency_key)
        existing = idempotent_messages.get(idem_key)
        if existing is not None:
            if existing["published"]:
                return existing["response"]
            await realtime.publish(realtime.channel_name(room_id), "message", existing["response"])
            room["history"].append(existing["response"]["data"])
            existing["published"] = True
            message_windows.setdefault((room_id, member_id), deque()).append(time.monotonic())
            return existing["response"]

        window_key = (room_id, member_id)
        timestamps = message_windows.setdefault(window_key, deque())
        now = time.monotonic()
        while timestamps and now - timestamps[0] >= MESSAGE_WINDOW_SECONDS:
            timestamps.popleft()
        if len(timestamps) >= MESSAGE_WINDOW_MAX:
            retry_after = max(1, int(MESSAGE_WINDOW_SECONDS - (now - timestamps[0])))
            raise HTTPException(
                status_code=429,
                detail=f"Message rate limit reached. Try again in {retry_after} seconds.",
                headers={"Retry-After": str(retry_after)},
            )

        message = {
            "id": uuid.uuid4().hex,
            "user_id": member_id,
            "text": clean_text,
            "timestamp": now_iso(),
            "color": member["color"],
        }
        result = {
            "type": "message",
            "data": message,
        }
        if len(room["idempotency_order"]) >= 1000:
            old_member_id, old_key = room["idempotency_order"].popleft()
            idempotent_messages.pop((room_id, old_member_id, old_key), None)
        room["idempotency_order"].append((member_id, idempotency_key))
        record = {"response": result, "published": False}
        idempotent_messages[idem_key] = record
        await realtime.publish(realtime.channel_name(room_id), "message", result)
        room["history"].append(message)
        record["published"] = True
        timestamps.append(now)
        return result


@router.post("/api/rooms/{room_id}/typing")
async def typing_event(
    room_id: str,
    data: TypingRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, bool]:
    token = require_token(authorization)
    if not realtime.pusher_client:
        realtime.pusher_ready()
    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        member_id, member = next(
            (
                (user_id, room["active"].get(user_id) or room["reservations"].get(user_id))
                for user_id in set(room["active"]) | set(room["reservations"])
                if (room["active"].get(user_id) or room["reservations"].get(user_id))
                and secrets.compare_digest(
                    (room["active"].get(user_id) or room["reservations"].get(user_id))["membership_token"],
                    token,
                )
            ),
            (None, None),
        )
        if member_id is None or member is None:
            raise HTTPException(status_code=401, detail="Room session expired. Rejoin the group.")
        key = (room_id, member_id)
        now = time.monotonic()
        last_sent = typing_last_sent.get(key, 0.0)
        if now - last_sent < TYPING_INTERVAL_SECONDS:
            return {"accepted": False}
        await realtime.publish(
            realtime.channel_name(room_id),
            "typing",
            {"type": "typing", "user_id": member_id, "is_typing": data.is_typing},
        )
        typing_last_sent[key] = now
        return {"accepted": True}


@router.post("/api/rooms/{room_id}/leave")
async def leave_room(
    room_id: str,
    authorization: str | None = Header(default=None),
) -> dict[str, bool | int]:
    token = require_token(authorization)
    async with state_lock:
        room = room_state(room_id)
        member_id = next(
            (
                user_id
                for user_id in set(room["active"]) | set(room["reservations"])
                if (member := room["active"].get(user_id) or room["reservations"].get(user_id))
                and secrets.compare_digest(member["membership_token"], token)
            ),
            None,
        )
        if member_id is None:
            return {"left": True}
        member = room["active"].get(member_id)
        room["reservations"].pop(member_id, None)
        if member is not None:
            member["membership_token"] = ""
            member["leaving"] = True
        while len(room["offline"]) > MAX_OFFLINE_MEMBERS:
            room["offline"].pop(next(iter(room["offline"])))
        prune_reservations(room)
        if not room["active"] and not room["reservations"]:
            schedule_cleanup_locked(room_id, room)
        roster = roster_payload(room_id, room)
    await publish_roster(room_id, room)
    return {"left": True, "online_count": roster["online_count"]}
