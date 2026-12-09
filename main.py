"""Compatibility entry point for running the Room20 FastAPI application."""

from room20.app import app
from room20.config import (
    MAX_OFFLINE_MEMBERS,
    MAX_REQUEST_BYTES,
    MAX_USERS,
    MESSAGE_LIMIT,
    MESSAGE_WINDOW_MAX,
    MESSAGE_WINDOW_SECONDS,
    RESERVATION_SECONDS,
    ROOM_TTL_SECONDS,
    TYPING_INTERVAL_SECONDS,
)
from room20 import realtime
from room20.state import idempotent_messages, message_windows, rooms, state_lock, typing_last_sent

pusher_client = realtime.pusher_client

__all__ = [
    "app",
    "idempotent_messages",
    "message_windows",
    "pusher_client",
    "realtime",
    "rooms",
    "state_lock",
    "typing_last_sent",
]
