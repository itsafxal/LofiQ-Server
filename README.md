# LofiQ Listen Together Server

Lightweight real-time **Listen Together** sync backend for **LofiQ Music** built with **Go**, **Gorilla WebSockets**, and **MongoDB Atlas** — ready for one-click Docker deployment on **Koyeb**.

Designed to eliminate Firebase Firestore read/write overhead by running live room synchronization in memory over persistent WebSockets while persisting room snapshots to MongoDB only on room creation and track changes.

---

## Features
- **Zero-Heartbeat Database Cost:** Participant presence (`listenerCount`), play/pause, seek updates, and emoji reactions (`🔥`, `❤️`, `🎵`, `👏`, `🎉`, `😍`, `✨`) sync instantly over WebSockets (`wss://`) in server RAM without per-interval database writes.
- **MongoDB Atlas Persistence + 12h Auto-Cleanup:** Rooms (`SRG-XXXXXXXX`) persist across server restarts/sleep and automatically expire via MongoDB's native TTL index on `expiresAt` (`12 hours`). Runs in pure in-memory mode automatically if `MONGODB_URI` is not set.
- **Host Token Security:** Room creation returns a cryptographic `hostToken` (stored as SHA-256 hash) so only the room host can broadcast playback updates or close the room.
- **Brute-Force Protection:** Per-IP sliding-window rate limiting on room creation and lookup endpoints.
- **Ultra-Lightweight Docker Image:** Multi-stage Alpine static Go binary (~18 MB runtime image, ~15–30 MB RAM).

---

## API & WebSocket Endpoints
- `GET /` & `GET /health` — Service health & active room/connection metrics (`200 OK`)
- `POST /api/rooms` — Create a new `SRG-XXXXXXXX` room and receive `hostToken` + `wsPath`
- `GET /api/rooms/{code}` — Lookup active room metadata (`roomName`, `hostName`, `listenerCount`)
- `GET /ws/rooms/{code}?role=host|guest&participantId=...&token=...` — Live WebSocket room sync (`snapshot`, `state_sync`, `reaction`, `listeners_updated`, `room_closed`)

---

## Deploying on Koyeb
1. Create a free cluster on **MongoDB Atlas** (`M0 Free`) and copy your connection string (`MONGODB_URI`). Allow network access (`0.0.0.0/0`) in MongoDB Atlas Network Access so Koyeb can connect.
2. In **Koyeb Dashboard**, click **Create Web Service → GitHub**, and select `itsafxal/LofiQ-Server`.
3. Choose **Builder: Dockerfile** (auto-detected from [`Dockerfile`](./Dockerfile)).
4. Add environment variables in Koyeb:
   - `MONGODB_URI` = `mongodb+srv://<user>:<password>@<cluster>.mongodb.net/?retryWrites=true&w=majority`
   - `MONGODB_DB` = `lofiq_sync` *(optional)*
   - `APP_SHARED_KEY` = *(optional secret header `X-App-Key`)*
5. Set exposed port to **`8080`** and health check path to **`/health`** (or `/`), then deploy!

---

## Environment Variables
See [`.env.example`](./.env.example).

---

## License
This project is licensed under the **GNU General Public License v3.0 (GPL-3.0)** — see the [`LICENSE`](./LICENSE) file for details.
