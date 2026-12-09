from __future__ import annotations

import asyncio
from collections import deque
from typing import Any

rooms: dict[str, dict[str, Any]] = {}
state_lock = asyncio.Lock()
message_windows: dict[tuple[str, str], deque[float]] = {}
typing_last_sent: dict[tuple[str, str], float] = {}
idempotent_messages: dict[tuple[str, str, str], dict[str, Any]] = {}
