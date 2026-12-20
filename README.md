<p align="left">
  <img src="./docs/assets/harbor-logo.jpg" alt="Harbor" width="96" />
</p>

# Harbor

A Redis-backed background job and webhook delivery queue built with Node.js, Express, and Lua scripts.

Send an HTTP `POST /jobs` request with a target URL and JSON payload. Harbor stores the job in Redis, and the worker process delivers it with configurable timeouts, retries, dead-letter replay, and HMAC-SHA256 request signing.

---

## How it works

- **Two processes, one Redis store:**
  - `src/server.js` runs the Express HTTP API (`POST /jobs`, status inspection, queue stats, DLQ inspection/replay, health check).
  - `src/workers/index.js` runs the worker pool (`concurrency = 3`) and the 1-second scheduler/recovery loop (`src/services/scheduler.js`).
- **Atomic Lua state machine:** Job creation, claiming, delayed promotion, expired-lease recovery, and DLQ replay run inside Redis Lua scripts (`src/services/scripts/`): `createJob.lua`, `claimJob.lua`, `promoteJob.lua`, `recoverJob.lua`, and `retryDeadJob.lua`.
- **Fixed lease + `ownershipToken` fencing:** `claimJob.lua` assigns a UUID `ownershipToken` and sets a fixed lease in `harbor:queue:leases` at `now + timeoutMs + 10000` (up to 40s since `timeoutMs` caps at 30,000 ms). Workers verify `ownershipToken` before incrementing `attempts`, completing, failing, or cleaning up, and `recoverJob.lua` reclaims expired leases.
- **Retry classification & equal jitter:** Permanent `4xx` responses (excluding `408` and `429`) move straight to `dead` on attempt 1. `5xx` responses, `408`, `429`, timeouts, and network errors (except `ERR_INVALID_URL`) schedule retries in `harbor:queue:delayed` up to `maxAttempts` (`3`) using `1000 * 2^(attempts - 1) * (0.5 + rand * 0.5)` ms.
- **Optional idempotency:** When `idempotencyKey` is provided to `POST /jobs`, Harbor hashes `{ url, method, headers, payload, timeoutMs }` and returns `200` with the existing `jobId` on match or `409` on mismatch. When omitted, no `harbor:idempotency:*` key is created.
- **Graceful shutdown:** On `SIGINT` or `SIGTERM`, the worker stops claiming new jobs, drains active deliveries and scheduler ticks via `Promise.allSettled`, and closes Redis via `redis.quit()`.

---

## Quickstart

### 1. Install dependencies and start Redis

```bash
npm install
docker compose up -d
```

### 2. Configure `.env`

```env
PORT=3000
REDIS_URL=redis://localhost:6379
HARBOR_SIGNING_SECRET=harbor-dev-secret
```

### 3. Start the API, worker, and local receiver

```bash
# Terminal 1: HTTP API
npm start

# Terminal 2: Worker + scheduler/recovery loop
npm run worker

# Terminal 3 (optional): Local receiver that verifies HMAC signatures on port 4000
node test.js
```

> `test.js` reads `process.env.HARBOR_SIGNING_SECRET` directly without `dotenv` and defaults to `harbor-dev-secret`.

### 4. Enqueue a job

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "url": "http://localhost:4000/webhook",
    "payload": { "event": "invoice.paid", "id": "inv_42" },
    "idempotencyKey": "inv_42_paid"
  }'
```

---

## API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/jobs` | Enqueue a job (`url`, `payload`; optional `method`, `headers`, `timeoutMs`, `idempotencyKey`). Returns `201`, `200` (idempotent replay), `400`, or `409`. |
| `GET` | `/jobs/:jobId` | Fetch job state, attempts, `lastAttemptStatusCode`, `lastAttemptDuration`, and error info (`404` if missing). |
| `GET` | `/jobs/dead` | List all jobs in the dead-letter queue (`harbor:queue:dead`). |
| `POST` | `/jobs/:jobId/retry` | Atomically move a dead job back to `waiting` and reset `attempts` to `0`. |
| `GET` | `/stats` | Live Redis queue depths (`waiting`, `processing`, `delayed`, `dead`). |
| `GET` | `/health` | Pings Redis (`200` connected, `503` disconnected). |

**`POST /jobs` field constraints:**
- `url`: required, `http:` or `https:`
- `payload`: required, non-null
- `method`: `POST`, `PUT`, or `PATCH` (default `POST`)
- `headers`: plain object (default `{}`)
- `timeoutMs`: `100`–`30000` (default `5000`)
- `idempotencyKey`: optional string (`maxAttempts` is initialized to `3`)

---

## Webhook Verification

Each outgoing request serializes `payload` once into `rawBody`, signs `${timestamp}.${rawBody}` with HMAC-SHA256 (`HARBOR_SIGNING_SECRET`, fallback `"harbor-dev-secret"`), and appends these headers after caller `headers` so they cannot be spoofed:

- `X-Harbor-Signature`: `sha256=<hex>`
- `X-Harbor-Timestamp`: Unix epoch milliseconds
- `X-Harbor-Job-Id`: Stable job UUID (use for receiver-side deduplication)
- `X-Harbor-Attempt`: 1-based attempt number

```js
const crypto = require("crypto");

function verifyHarborWebhook(req, rawBody, secret) {
  const signature = req.headers["x-harbor-signature"] || "";
  const timestamp = req.headers["x-harbor-timestamp"] || "";

  if (!timestamp || Math.abs(Date.now() - Number(timestamp)) > 5 * 60 * 1000) {
    return false;
  }

  const expected =
    "sha256=" +
    crypto.createHmac("sha256", secret).update(`${timestamp}.${rawBody}`).digest("hex");

  const sigBuf = Buffer.from(signature, "utf8");
  const expBuf = Buffer.from(expected, "utf8");

  return sigBuf.length === expBuf.length && crypto.timingSafeEqual(sigBuf, expBuf);
}
```

---

## Tests

The integration suite runs against Redis DB `1` (`redis://localhost:6379/1`, flushed before each test) and an in-process mock HTTP receiver:

```bash
node --test tests/harbor.test.js
```

---

## Docs

A standalone zero-build Tailwind reference page is available at [`docs/index.html`](./docs/index.html).
