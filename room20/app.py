from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from starlette.staticfiles import StaticFiles

from .config import STATIC_DIR
from .middleware import BoundedBodyMiddleware
from .routes import messages, pusher, rooms, system
from .state import rooms as room_store


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield
    tasks = [
        room["cleanup_task"]
        for room in room_store.values()
        if room.get("cleanup_task") is not None
    ]
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="Room20 Group Chat", lifespan=lifespan)
app.add_middleware(BoundedBodyMiddleware)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
app.include_router(system.router)
app.include_router(rooms.router)
app.include_router(messages.router)
app.include_router(pusher.router)
