from __future__ import annotations

import asyncio
import secrets
import time
from urllib.parse import parse_qs

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from .. import realtime
from ..config import MAX_OFFLINE_MEMBERS, MAX_USERS, logger
from ..room_service import (
    prune_reservations,
    room_state,
    schedule_cleanup_locked,
    token_membership,
)
from ..state import rooms, state_lock
from ..realtime import room_for_webhook_channel

router = APIRouter()


@router.post("/api/pusher/auth")
async def pusher_auth(request: Request) -> JSONResponse:
    client = realtime.pusher_ready()
    form = parse_qs((await request.body()).decode("utf-8", errors="replace"))
    fields = {key: values[-1] for key, values in form.items() if values}
    room_id = fields.get("room_id", "")
    user_id = fields.get("user_id", "")
    token = fields.get("membership_token", "")
    socket_id = fields.get("socket_id", "")
    requested_channel = fields.get("channel_name", "")
    realtime.validate_presence_request(room_id, requested_channel, user_id, socket_id)

    async with state_lock:
        room = room_state(room_id)
        prune_reservations(room)
        member = token_membership(room, user_id, token)
        if user_id in room["active"]:
            if not secrets.compare_digest(room["active"][user_id]["membership_token"], token):
                raise HTTPException(status_code=409, detail="This user ID is already connected.")
        elif user_id not in room["reservations"] or member["expires_at"] <= time.monotonic():
            raise HTTPException(status_code=401, detail="Join reservation expired. Please rejoin.")
        if len(room["active"]) + len(room["reservations"]) > MAX_USERS:
            raise HTTPException(status_code=403, detail=f"Group is full ({MAX_USERS}/{MAX_USERS} members).")

    try:
        auth_data = await asyncio.to_thread(
            client.authenticate,
            requested_channel,
            socket_id,
            {"user_id": user_id, "user_info": {"color": member["color"]}},
        )
    except Exception as exc:
        logger.exception("Pusher channel authorization failed for room %s", room_id)
        raise HTTPException(status_code=502, detail="Could not authorize the live chat connection.") from exc
    return JSONResponse(auth_data)


@router.post("/api/pusher/webhook")
async def pusher_webhook(request: Request) -> Response:
    client = realtime.pusher_ready()
    body = await request.body()
    try:
        webhook = client.validate_webhook(
            key=request.headers.get("X-Pusher-Key", ""),
            signature=request.headers.get("X-Pusher-Signature", ""),
            body=body.decode("utf-8"),
        )
        if not isinstance(webhook, dict) or not isinstance(webhook.get("events"), list):
            raise ValueError("Invalid webhook payload or signature")
    except Exception as exc:
        logger.warning("Rejected invalid Pusher webhook signature")
        raise HTTPException(status_code=401, detail="Invalid Pusher webhook signature.") from exc

    changed_rooms: set[str] = set()
    async with state_lock:
        for event in webhook.get("events", []):
            channel_room = room_for_webhook_channel(event.get("channel", ""))
            if channel_room is None:
                continue
            room_id, room = channel_room
            user_id = event.get("user_id")
            if not isinstance(user_id, str):
                continue

            if event.get("name") == "member_added":
                prune_reservations(room)
                reservation = room["reservations"].pop(user_id, None)
                existing = room["active"].get(user_id)
                if reservation is not None:
                    room["active"][user_id] = reservation
                    room["offline"].pop(user_id, None)
                    task = room.get("cleanup_task")
                    if task is not None and not task.done():
                        task.cancel()
                    room["cleanup_task"] = None
                    changed_rooms.add(room_id)
                elif existing is None:
                    logger.info("Ignoring Pusher member_added without a valid reservation for %s", user_id)

            elif event.get("name") == "member_removed":
                member = room["active"].pop(user_id, None)
                reservation = room["reservations"].pop(user_id, None)
                color = (member or reservation or {}).get("color")
                if member is not None or reservation is not None:
                    if color:
                        room["offline"][user_id] = color
                        while len(room["offline"]) > MAX_OFFLINE_MEMBERS:
                            room["offline"].pop(next(iter(room["offline"])))
                    changed_rooms.add(room_id)
                    prune_reservations(room)
                    if not room["active"] and not room["reservations"]:
                        schedule_cleanup_locked(room_id, room)

    for room_id in changed_rooms:
        room = rooms.get(room_id)
        if room is not None:
            await realtime.publish_roster(room_id, room)
    return Response(status_code=200)
