# Distributed Video Storage & Streaming Platform

A self-hosted video platform, similar in spirit to Cloudinary or Mux, built from the storage layer up. Videos are uploaded in chunks, transcoded to adaptive-bitrate HLS, and stored on a **cluster of 9 storage nodes in 3 failure zones** using **Reed-Solomon erasure coding implemented from scratch**. The cluster detects failed nodes and corrupted data and repairs both automatically, and videos keep playing while it does.

**Live demo:** _add link_ · **Demo video:** _add link_

> 📽️ _Add a GIF here: upload a video, kill nodes, playback continues, repair runs._

---

## Highlights

- **Erasure coding written from scratch.** Reed-Solomon (5 data + 4 parity) over GF(256) with a Cauchy matrix. Any 5 of the 9 pieces rebuild the data, so a part survives the loss of **any 4 nodes or a whole zone**, at **1.8× storage overhead** instead of 3× for triple replication.
- **Zone-aware placement.** Each part's 9 pieces are spread 3 per zone. Inside a zone, the node is chosen by **"power of two choices"**: pick 2 random nodes and use the emptier one.
- **Reads that keep working during failures.** A normal read fetches one byte range from one node, with no decoding. If that node is down, or the bytes fail their SHA-256 check, the gateway reads the same range from 5 other pieces and rebuilds **just that segment** on the fly.
- **Self-healing.** Heartbeats detect dead nodes, a background scrubber verifies checksums, and rate-limited repair workers rebuild missing or corrupted pieces onto healthy nodes.
- **Event-driven transcoding.** Kafka separates uploading from processing. Workers use FFmpeg to produce 360p, 720p and 1080p HLS renditions (never upscaling the source) plus a thumbnail.
- **Secure uploads straight from the browser.** The customer's server signs an expiring upload URL with HMAC-SHA256 using the SDK, so the API secret never reaches the browser. Uploads are chunked and resumable, and every chunk is verified with a checksum.
- **Multi-tenant accounts.** JWT sessions, scrypt password hashing, API secrets encrypted at rest with AES-256-GCM, and role-based API keys (`admin`, `upload`, `read`).

---

## Architecture

```
              ┌──────────────┐        ┌──────────────────┐
  Browser ───▶│  Dashboard   │        │ Customer app     │  signs upload URLs
              │ React + HLS  │        │ (aman-demo + SDK)│  with its API secret
              └──────┬───────┘        └────────┬─────────┘
                     │  REST / HLS             │ signed URL
                     ▼                         ▼
              ┌─────────────────────────────────────────┐
              │                 Gateway                 │  auth, uploads, playback,
              │                (Express)                │  degraded reads
              └──┬──────────────┬──────────────┬────────┘
                 │              │              │ video.uploaded / blob.check
          MongoDB│        Redis │              ▼
         metadata│   node state,│        ┌───────────┐
                 │        locks │        │   Kafka   │
                 │              │        └─┬───────┬─┘
                 │              │          │       │
                 │              │          ▼       ▼
                 │              │  ┌────────────┐ ┌──────────────────────────┐
                 │              │  │ Processing │ │       Maintenance        │
                 │              │  │  workers   │ │ monitor · scrubber ·     │
                 │              │  │  (FFmpeg)  │ │ repair                   │
                 │              │  └─────┬──────┘ └────────────┬─────────────┘
                 ▼              ▼        ▼                     ▼
      ┌─────────────────────────────────────────────────────────────────┐
      │                   Storage nodes (internal only)                 │
      │   Zone A: A1 A2 A3    │    Zone B: B1 B2 B3   │  Zone C: C1 C2 C3│
      └─────────────────────────────────────────────────────────────────┘
```

### How a video moves through the system

1. **Sign.** The customer's backend calls `createUploadUrl()` from the SDK, which returns a signed, expiring URL.
2. **Upload.** The browser calls `POST /uploads/start`, then sends chunks with `PUT /uploads/:cloud/:publicId/chunks/:n`. Each chunk is checksummed and stored on the cluster. An interrupted upload can resume from where it stopped.
3. **Queue.** `POST .../complete` marks the video `UPLOADED` and publishes `video.uploaded` to Kafka.
4. **Transcode.** A worker downloads the original, runs FFmpeg, groups the HLS segments into parts, erasure-codes each part into 9 pieces, and writes them across the zones. The video becomes `READY`.
5. **Play.** `GET /play/:cloud/:publicId/master.m3u8` serves the HLS stream. Each segment comes from a single node, or is rebuilt on the fly if that node is unavailable.
6. **Heal.** Any failed write or read publishes `blob.check` to Kafka. Duplicate checks are suppressed in Redis, and the maintenance service rebuilds whatever is missing.

---

## Design decisions

| Decision | Why |
|---|---|
| **Erasure coding (5+4) instead of 3× replication** | It tolerates 4 lost pieces instead of 2, with 40% less storage. The cost is CPU when rebuilding, which only happens on failures. Replication is still available (`PART_SCHEME=replica`) for comparison. |
| **Parts are split at segment boundaries** | Every HLS segment sits inside exactly one data piece, so a normal read is a single byte-range request with **no decoding**. Decoding only happens on degraded reads. |
| **3 pieces per zone** | Losing an entire zone takes out 3 pieces, which still leaves 6, one more than needed. |
| **Power of two choices** | Balances disk usage nearly as well as always picking the emptiest node, without sending every write to that same node. |
| **Kafka between the gateway and the workers** | Uploads return immediately. Transcoding scales by adding workers, and jobs survive a worker crash. |
| **A SHA-256 checksum on every piece and segment** | Catches silent disk corruption (bit rot) on reads and during scrubbing, not only when a node is down. |
| **Writes to temp files, then an atomic rename** | A crash never leaves a half-written piece behind. Each node clears its `tmp/` folder on startup. |
| **Rate-limited repair** | Rebuilding after a failure must not starve live playback of disk and network bandwidth. |

---

## Project structure

```
├── gateway/            Public API: accounts, API keys, chunked uploads, HLS playback
│   └── routes/         accounts · uploads · signedUpload · play · files
├── storage-node/       Stores pieces on disk, verifies checksums, sends heartbeats
├── processing-worker/  Kafka consumer: FFmpeg → HLS → erasure-coded parts
├── maintenance/        Failure monitor, integrity scrubber, repair worker
├── shared/             Code used by all services
│   ├── erasure.js      Reed-Solomon over GF(256)
│   ├── placement.js    Zone-aware placement, power of two choices
│   ├── parts.js        Groups segments into replicated or erasure-coded parts
│   ├── models.js       MongoDB schemas
│   ├── settings.js     Cluster-wide constants (zones, EC_DATA, EC_PARITY, …)
│   └── nodes.json      The 9 storage nodes and their zones
├── sdk/                Customer SDK: request signing, signed upload URLs
├── dashboard/          React + TypeScript + Tailwind admin UI with an HLS player
└── aman-demo/          Example customer app that uses the SDK
```

---

## Tech stack

**Backend:** Node.js, Express 5, KafkaJS, Redis, MongoDB (Mongoose), FFmpeg
**Frontend:** React 19, TypeScript, Vite, Tailwind CSS, hls.js
**Algorithms and security:** Reed-Solomon erasure coding, HMAC-SHA256, AES-256-GCM, scrypt, JWT

---

## Running locally

### Prerequisites

- Node.js **20.6+** (the services use `--env-file`)
- **FFmpeg** on your `PATH`
- Docker, for MongoDB, Redis and Kafka

### 1. Start the infrastructure

```bash
docker run -d --name mongo -p 27017:27017 mongo:7
docker run -d --name redis -p 6379:6379 redis:7
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

### 2. Configure

Each service reads its own `.env` file. Copy the example file in each service folder and fill in the values:

```bash
cp gateway/.env.example gateway/.env   # repeat for each service
```

Generate a fresh `INTERNAL_TOKEN`, `MASTER_KEY` and `JWT_SECRET`, for example with `openssl rand -hex 32`. `INTERNAL_TOKEN` must be the same in every service.

| Service | Key variables |
|---|---|
| gateway | `PORT=3000`, `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN`, `MASTER_KEY`, `JWT_SECRET`, `CHUNK_SIZE_MB`, `UPLOAD_IDLE_MINUTES` |
| storage-node | `INTERNAL_TOKEN`, `REDIS_URL` (node ID, zone, port and data dir come from `shared/nodes.json`) |
| processing-worker | `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN`, `WORK_DIR`, `PART_SCHEME=ec` |
| maintenance | `MONGO_URL`, `REDIS_URL`, `KAFKA_BROKER`, `INTERNAL_TOKEN`, `DEAD_AFTER_SECONDS`, `REPAIR_PAUSE_MS`, `SCRUB_EVERY_MINUTES` |
| aman-demo | `PORT=4000`, `GATEWAY_URL`, `CLOUD_NAME`, `API_KEY`, `API_SECRET` |

### 3. Install and start

Run `npm install` in each service folder, then start each of these in its own terminal:

```bash
cd storage-node      && npm run nodes   # all 9 nodes on ports 7001–7009
cd gateway           && npm run dev     # http://localhost:3000
cd processing-worker && npm run dev
cd maintenance       && npm run dev
cd dashboard         && npm run dev     # http://localhost:5173
cd aman-demo         && npm run dev     # http://localhost:4000 (optional)
```

To get API keys for the demo app, sign up in the dashboard and create a key, or run `node create-demo-key.js` in `gateway/` while the gateway is running.

---

## Try breaking it

```bash
# Upload a video and wait until it's READY, then stop one zone plus one more node:
# stop the storage-node process and restart only the survivors
cd storage-node && node start-nodes.js A2 A3 B1 B2 B3 C1 C2
```

- Playback continues through **degraded reads**: the gateway logs `Degraded read: …`.
- After `DEAD_AFTER_SECONDS`, the maintenance service marks the nodes dead and rebuilds their pieces onto surviving nodes in the same zones.
- To test bit rot, flip a byte in a file under `storage-node/data/<node>/files/`. The next read or scrub detects the checksum mismatch and repairs it.

---

## API overview

| Method | Endpoint | Auth | Purpose |
|---|---|---|---|
| `POST` | `/accounts/signup`, `/accounts/login` | — | Create an account or log in (JWT) |
| `POST` | `/accounts/logout-all` | JWT | Invalidate all sessions |
| `GET`/`POST`/`DELETE` | `/keys` | JWT | Manage role-based API keys |
| `GET` | `/videos` | JWT | List the account's videos |
| `POST` | `/uploads/start` | Signed URL | Begin a chunked upload |
| `PUT` | `/uploads/:cloud/:publicId/chunks/:n` | Upload session | Upload one chunk |
| `GET` | `/uploads/:cloud/:publicId` | Upload session | Check upload progress, to resume |
| `POST` | `/uploads/:cloud/:publicId/complete` | Upload session | Finish the upload and queue transcoding |
| `GET` | `/play/:cloud/:publicId/*` | Public (READY only) | HLS playlists and segments |
| `GET` | `/videos/:cloud/:video/*` | API key (`read`) | Raw file access |

---

## Limitations and future work

- **The demo deployment runs on one machine.** Zones there are logical, not separate data centers. The placement and repair logic would be the same across real machines.
- **Metadata (MongoDB) and coordination (Redis) aren't replicated** in this setup, so they are single points of failure.
- **Planned:**
  - automated chaos tests (randomly kill nodes and corrupt bytes, then check the data)
  - throughput and repair-time benchmarks
  - rebalancing data when nodes are added
  - a CDN cache in front of `/play`
  - Docker Compose for one-command setup

---
