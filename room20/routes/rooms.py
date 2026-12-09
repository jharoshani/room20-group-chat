from __future__ import annotations

import secrets
import time
import uuid
from collections import deque
from typing import Any

from fastapi import APIRouter, HTTPException

from .. import realtime
from ..config import MAX_USERS, RESERVATION_SECONDS, ROOM_PATTERN
from ..models import CreateRoomResponse, JoinRequest
from ..room_service import (
    new_user_id,
    prune_reservations,
    room_state,
    schedule_cleanup_locked,
    user_color,
)
from ..state import rooms, state_lock

router = APIRouter()


@router.post("/api/rooms/create", response_model=CreateRoomResponse)
async def create_room() -> CreateRoomResponse:
    async with state_lock:
        for _ in range(100):
            room_id = f"room{secrets.randbelow(100_000):05d}"
            if room_id not in rooms:
                break
        else:
            raise HTTPException(status_code=503, detail="Could not create a unique room. Please retry.")

        room: dict[str, Any] = {
            "generation": uuid.uuid4().hex,
            "active": {},
            "reservations": {},
            "offline": {},
            "history": deque(maxlen=50),
            "idempotency_order": deque(),
            "cleanup_task": None,
        }
        rooms[room_id] = room
        schedule_cleanup_locked(room_id, room)
        return CreateRoomResponse(room_id=room_id)


@router.get("/api/rooms/{room_id}/validate")
async def validate_room(room_id: str) -> dict[str, Any]:
    if not ROOM_PATTERN.fullmatch(room_id):
        raise HTTPException(status_code=404, detail="Group not found. Check the Room ID.")
    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        if len(room["active"]) + len(room["reservations"]) >= MAX_USERS:
            raise HTTPException(status_code=403, detail=f"Group is full ({MAX_USERS}/{MAX_USERS} members).")
        return {
            "room_id": room_id,
            "online_count": len(room["active"]),
            "max_users": MAX_USERS,
        }


@router.post("/api/rooms/{room_id}/join")
async def join_room(room_id: str, data: JoinRequest) -> dict[str, str]:
    realtime.pusher_ready()
    if not ROOM_PATTERN.fullmatch(room_id):
        raise HTTPException(status_code=404, detail="Group not found. Check the Room ID.")
    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        if len(room["active"]) + len(room["reservations"]) >= MAX_USERS:
            raise HTTPException(status_code=403, detail=f"Group is full ({MAX_USERS}/{MAX_USERS} members).")
        occupied = set(room["active"]) | set(room["reservations"]) | set(room["offline"])
        user_id = new_user_id(occupied)
        token = secrets.token_urlsafe(32)
        color = user_color(data.color_key)
        room["reservations"][user_id] = {
            "membership_token": token,
            "expires_at": time.monotonic() + RESERVATION_SECONDS,
            "color": color,
        }
        room["offline"].pop(user_id, None)
        return {
            "room_id": room_id,
            "user_id": user_id,
            "membership_token": token,
            "color": color,
        }
