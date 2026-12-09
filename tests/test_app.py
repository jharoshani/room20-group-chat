from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlencode

import pytest
from fastapi.testclient import TestClient

import main


class FakePusher:
    def __init__(self) -> None:
        self.events: list[tuple[str, str, dict[str, Any]]] = []
        self.webhook_events: list[dict[str, Any]] = []
        self.fail_next_trigger = False
        self.invalid_webhook = False

    def trigger(self, channel: str, event: str, data: dict[str, Any]) -> None:
        if self.fail_next_trigger:
            self.fail_next_trigger = False
            raise RuntimeError("simulated Pusher failure")
        self.events.append((channel, event, data))

    def authenticate(
        self,
        channel: str,
        socket_id: str,
        custom_data: dict[str, Any] | None = None,
    ) -> dict[str, str]:
        return {"auth": "test-auth", "channel_data": "test-channel-data"}

    def validate_webhook(self, key: str, signature: str, body: str) -> dict[str, Any] | None:
        if self.invalid_webhook:
            return None
        return {"events": self.webhook_events}


@pytest.fixture
def test_client(monkeypatch: pytest.MonkeyPatch):
    fake_pusher = FakePusher()
    monkeypatch.setattr(main.realtime, "pusher_client", fake_pusher)
    with TestClient(main.app) as client:
        yield client, fake_pusher
    main.rooms.clear()
    main.message_windows.clear()
    main.typing_last_sent.clear()
    main.idempotent_messages.clear()


def create_room(client: TestClient) -> str:
    response = client.post("/api/rooms/create")
    assert response.status_code == 200
    return response.json()["room_id"]


def join_room(client: TestClient, room_id: str) -> dict[str, str]:
    response = client.post(
        f"/api/rooms/{room_id}/join",
        json={"color_key": "1" * 32},
    )
    assert response.status_code == 200
    return response.json()


def test_room_creation_and_atomic_capacity_limit(test_client) -> None:
    client, _ = test_client
    room_id = create_room(client)
    assert room_id.startswith("room") and len(room_id) == 9

    with ThreadPoolExecutor(max_workers=24) as executor:
        responses = list(
            executor.map(
                lambda _: client.post(
                    f"/api/rooms/{room_id}/join",
                    json={"color_key": "1" * 32},
                ),
                range(24),
            )
        )

    assert sum(response.status_code == 200 for response in responses) == main.MAX_USERS
    assert sum(response.status_code == 403 for response in responses) == 4
    assert client.get(f"/api/rooms/{room_id}/validate").status_code == 403


def test_messages_are_limited_and_idempotent(test_client) -> None:
    client, fake_pusher = test_client
    room_id = create_room(client)
    member = join_room(client, room_id)
    headers = {"Authorization": f"Bearer {member['membership_token']}"}

    first = client.post(
        f"/api/rooms/{room_id}/messages",
        headers={**headers, "X-Idempotency-Key": "retry-key"},
        json={"text": "  hello  "},
    )
    assert first.status_code == 200
    assert first.json()["data"]["text"] == "hello"

    retry = client.post(
        f"/api/rooms/{room_id}/messages",
        headers={**headers, "X-Idempotency-Key": "retry-key"},
        json={"text": "hello"},
    )
    assert retry.status_code == 200
    assert retry.json()["data"]["id"] == first.json()["data"]["id"]

    for index in range(main.MESSAGE_WINDOW_MAX - 1):
        response = client.post(
            f"/api/rooms/{room_id}/messages",
            headers={**headers, "X-Idempotency-Key": f"message-{index}"},
            json={"text": "hello"},
        )
        assert response.status_code == 200

    limited = client.post(
        f"/api/rooms/{room_id}/messages",
        headers={**headers, "X-Idempotency-Key": "over-limit"},
        json={"text": "one too many"},
    )
    assert limited.status_code == 429
    assert len(fake_pusher.events) == main.MESSAGE_WINDOW_MAX


def test_message_retry_after_pusher_failure_reuses_message_id(test_client) -> None:
    client, fake_pusher = test_client
    room_id = create_room(client)
    member = join_room(client, room_id)
    headers = {
        "Authorization": f"Bearer {member['membership_token']}",
        "X-Idempotency-Key": "failed-once",
    }
    fake_pusher.fail_next_trigger = True

    failed = client.post(
        f"/api/rooms/{room_id}/messages",
        headers=headers,
        json={"text": "retry me"},
    )
    assert failed.status_code == 502

    retried = client.post(
        f"/api/rooms/{room_id}/messages",
        headers=headers,
        json={"text": "retry me"},
    )
    assert retried.status_code == 200
    assert len(main.rooms[room_id]["history"]) == 1
    assert len(fake_pusher.events) == 1


def test_pusher_presence_channel_auth_uses_room_membership_token(test_client) -> None:
    client, _ = test_client
    room_id = create_room(client)
    member = join_room(client, room_id)
    form = urlencode(
        {
            "socket_id": "1234.5678",
            "channel_name": f"presence-{room_id}",
            "room_id": room_id,
            "user_id": member["user_id"],
            "membership_token": member["membership_token"],
        }
    )

    response = client.post(
        "/api/pusher/auth",
        content=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    assert response.status_code == 200
    assert response.json()["auth"] == "test-auth"


def test_presence_webhook_tracks_active_and_offline_users(test_client) -> None:
    client, fake_pusher = test_client
    room_id = create_room(client)
    member = join_room(client, room_id)
    fake_pusher.webhook_events = [
        {
            "name": "member_added",
            "channel": f"presence-{room_id}",
            "user_id": member["user_id"],
        }
    ]

    added = client.post(
        "/api/pusher/webhook",
        headers={"X-Pusher-Key": "test", "X-Pusher-Signature": "test"},
        content=b'{"events":[]}',
    )
    assert added.status_code == 200

    headers = {"Authorization": f"Bearer {member['membership_token']}"}
    snapshot = client.get(f"/api/rooms/{room_id}/history", headers=headers).json()
    assert [entry["user_id"] for entry in snapshot["online"]] == [member["user_id"]]

    fake_pusher.webhook_events = [
        {
            "name": "member_removed",
            "channel": f"presence-{room_id}",
            "user_id": member["user_id"],
        }
    ]
    removed = client.post(
        "/api/pusher/webhook",
        headers={"X-Pusher-Key": "test", "X-Pusher-Signature": "test"},
        content=b'{"events":[]}',
    )
    assert removed.status_code == 200
    assert main.rooms[room_id]["offline"][member["user_id"]] == member["color"]


def test_oversized_request_body_is_rejected(test_client) -> None:
    client, _ = test_client
    response = client.post("/api/rooms/create", content=b"x" * (main.MAX_REQUEST_BYTES + 1))
    assert response.status_code == 413


def test_invalid_pusher_webhook_signature_is_rejected(test_client) -> None:
    client, fake_pusher = test_client
    fake_pusher.invalid_webhook = True
    response = client.post(
        "/api/pusher/webhook",
        headers={"X-Pusher-Key": "wrong", "X-Pusher-Signature": "invalid"},
        content=b'{"events":[]}',
    )
    assert response.status_code == 401
