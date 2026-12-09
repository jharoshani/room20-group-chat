from __future__ import annotations

import logging
import os
import re
import string
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("room20")

BASE_DIR = Path(__file__).resolve().parent.parent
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
