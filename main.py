from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import string
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import pusher
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from starlette.staticfiles import StaticFiles

load_dotenv()

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("room20")

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
MAX_USERS = 20
MAX_REQUEST_BYTES = 8 * 1024
MESSAGE_LIMIT = 1_000
MESSAGE_WINDOW_SECONDS = 10.0
MESSAGE_WINDOW_MAX = 5
TYPING_INTERVAL_SECONDS = 1.5
RESERVATION_SECONDS = 10.0
ROOM_TTL_SECONDS = 5 * 60
MAX_OFFLINE_MEMBERS = 50
ROOM_PATTERN = re.compile(r"^room\d{5}$")
COLOR_KEY_PATTERN = re.compile(r"^[0-9a-f]{32}$")
USER_ALPHABET = string.ascii_lowercase + string.digits
PALETTE = ("#5F8570", "#8C7182", "#71869A", "#A17C5A", "#6F8F8A", "#967A62")

rooms: dict[str, dict[str, Any]] = {}
state_lock = asyncio.Lock()
message_windows: dict[tuple[str, str], deque[float]] = {}
typing_last_sent: dict[tuple[str, str], float] = {}
idempotent_messages: dict[tuple[str, str, str], dict[str, Any]] = {}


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


class CreateRoomResponse(BaseModel):
    room_id: str


class JoinRequest(BaseModel):
    color_key: str = Field(pattern=r"^[0-9a-f]{32}$")


class MessageRequest(BaseModel):
    text: str = Field(max_length=MESSAGE_LIMIT)


class TypingRequest(BaseModel):
    is_typing: bool


class BoundedBodyMiddleware:
    def __init__(self, app: Any, max_bytes: int = MAX_REQUEST_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope.get("method") in ("GET", "HEAD", "OPTIONS"):
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers", []))
        content_length = headers.get(b"content-length")
        if content_length:
            try:
                if int(content_length) > self.max_bytes:
                    await self._too_large(scope, receive, send)
                    return
            except ValueError:
                await self._too_large(scope, receive, send)
                return

        body = bytearray()
        more_body = True
        while more_body:
            message = await receive()
            body.extend(message.get("body", b""))
            if len(body) > self.max_bytes:
                await self._too_large(scope, receive, send)
                return
            more_body = message.get("more_body", False)

        sent = False

        async def replay_body() -> dict[str, Any]:
            nonlocal sent
            if sent:
                return {"type": "http.request", "body": b"", "more_body": False}
            sent = True
            return {"type": "http.request", "body": bytes(body), "more_body": False}

        await self.app(scope, replay_body, send)

    @staticmethod
    async def _too_large(scope: dict[str, Any], receive: Any, send: Any) -> None:
        response = JSONResponse(
            status_code=413,
            content={"detail": f"Request body exceeds {MAX_REQUEST_BYTES} bytes."},
        )
        await response(scope, receive, send)


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield
    tasks = [
        room["cleanup_task"]
        for room in rooms.values()
        if room.get("cleanup_task") is not None
    ]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="Room20 Group Chat", lifespan=lifespan)
app.add_middleware(BoundedBodyMiddleware)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def room_state(room_id: str) -> dict[str, Any]:
    room = rooms.get(room_id)
    if room is None:
        raise HTTPException(status_code=404, detail="Group not found. Check the Room ID.")
    return room


def pusher_ready() -> pusher.Pusher:
    if pusher_client is None:
        raise HTTPException(
            status_code=503,
            detail="Pusher is not configured. Set PUSHER_APP_ID, PUSHER_KEY, PUSHER_SECRET, and PUSHER_CLUSTER.",
        )
    return pusher_client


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


@app.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.api_route("/health", methods=["GET", "HEAD"])
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/config")
async def client_config() -> dict[str, Any]:
    key, cluster = credentials_for_client()
    return {"pusher_key": key, "pusher_cluster": cluster, "pusher_configured": bool(key and cluster)}


@app.post("/api/rooms/create", response_model=CreateRoomResponse)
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


@app.get("/api/rooms/{room_id}/validate")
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


@app.post("/api/rooms/{room_id}/join")
async def join_room(room_id: str, data: JoinRequest) -> dict[str, Any]:
    pusher_ready()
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


@app.post("/api/pusher/auth")
async def pusher_auth(request: Request) -> JSONResponse:
    client = pusher_ready()
    form = parse_qs((await request.body()).decode("utf-8", errors="replace"))
    fields = {key: values[-1] for key, values in form.items() if values}
    room_id = fields.get("room_id", "")
    user_id = fields.get("user_id", "")
    token = fields.get("membership_token", "")
    socket_id = fields.get("socket_id", "")
    requested_channel = fields.get("channel_name", "")
    if (
        not ROOM_PATTERN.fullmatch(room_id)
        or requested_channel != channel_name(room_id)
        or not re.fullmatch(r"user-[a-z0-9]{4}@\d{3}", user_id)
        or not re.fullmatch(r"\d+\.\d+", socket_id)
    ):
        raise HTTPException(status_code=400, detail="Invalid Pusher subscription request.")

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


@app.get("/api/rooms/{room_id}/history")
async def room_history(room_id: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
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


@app.post("/api/rooms/{room_id}/messages")
async def send_message(
    room_id: str,
    data: MessageRequest,
    request: Request,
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
    if not pusher_client:
        pusher_ready()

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
            await publish(channel_name(room_id), "message", existing["response"])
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
        await publish(channel_name(room_id), "message", result)
        room["history"].append(message)
        record["published"] = True
        timestamps.append(now)
        return result


@app.post("/api/rooms/{room_id}/typing")
async def typing_event(
    room_id: str,
    data: TypingRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, bool]:
    token = require_token(authorization)
    if not pusher_client:
        pusher_ready()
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
        await publish(
            channel_name(room_id),
            "typing",
            {"type": "typing", "user_id": member_id, "is_typing": data.is_typing},
        )
        typing_last_sent[key] = now
        return {"accepted": True}


@app.post("/api/rooms/{room_id}/leave")
async def leave_room(
    room_id: str,
    authorization: str | None = Header(default=None),
) -> dict[str, bool]:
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


@app.post("/api/pusher/webhook")
async def pusher_webhook(request: Request) -> Response:
    client = pusher_ready()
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
            room_id = get_room_id_from_channel(event.get("channel", ""))
            user_id = event.get("user_id")
            if room_id is None or not isinstance(user_id, str):
                continue
            room = rooms.get(room_id)
            if room is None:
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
            await publish_roster(room_id, room)
    return Response(status_code=200)
