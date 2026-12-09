# Room20

A small, text-only group chat built with FastAPI, vanilla JavaScript, and Pusher Channels. Rooms, message history, and presence are held in memory and are lost when the server restarts. Run one server worker/instance.

## Backend layout

The backend is organized under `room20/`: `config.py` holds limits and configuration, `state.py` owns the in-memory stores, `room_service.py` handles room membership and cleanup, `realtime.py` handles Pusher communication, and `routes/` groups HTTP endpoints by feature. `models.py` contains request/response models, `middleware.py` bounds request bodies, and `app.py` assembles the FastAPI application. Keep `main.py` as the application entry point (`main:app`).

## Local setup

1. Create a Pusher Channels app in the Pusher dashboard. Enable presence-channel webhooks for `member_added` and `member_removed`, and point the webhook URL at `https://YOUR_HOST/api/pusher/webhook`. Pusher must be able to reach this URL; for local end-to-end testing, expose the local server through an HTTPS tunnel and configure that public URL.
2. Copy `.env.example` to `.env` and fill in the app ID, key, secret, and cluster. Keep `.env` private; it is excluded by `.gitignore`. The secret is only read by the backend.
3. Install dependencies and start the service:

   ```powershell
   .\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
   .\.venv\Scripts\python.exe -m uvicorn main:app --reload
   ```

4. Open `http://127.0.0.1:8000`.

The app's `/health` endpoint works without Pusher credentials. Room joins require all four Pusher environment variables. The browser only receives the Pusher app key and cluster.

## Render

Use one web-service instance and one worker. Set the same four Pusher values as Render environment variables. Use `uvicorn main:app --host 0.0.0.0 --port $PORT` as the start command and `/health` as the health-check path. Confirm current Render and Pusher plan limits and pricing in their dashboards.

The room ID and message limits are deliberately small: rooms are deleted after five minutes empty, each room keeps its latest 50 messages and up to 50 offline member IDs, messages are limited to 1,000 characters and five per user every ten seconds, typing events are limited to one every 1.5 seconds, and request bodies are capped at 8 KB.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest
```

Tests use a fake Pusher client; they do not need real account credentials.
