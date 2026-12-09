from __future__ import annotations

from typing import Any

from fastapi import APIRouter
from fastapi.responses import FileResponse

from ..config import STATIC_DIR
from ..realtime import credentials_for_client

router = APIRouter()


@router.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@router.api_route("/health", methods=["GET", "HEAD"])
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/api/config")
async def client_config() -> dict[str, Any]:
    key, cluster = credentials_for_client()
    return {"pusher_key": key, "pusher_cluster": cluster, "pusher_configured": bool(key and cluster)}
