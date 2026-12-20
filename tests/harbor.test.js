require("dotenv").config();

const { describe, it, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const http = require("node:http");
const { createHmac } = require("node:crypto");

// Use isolated Redis DB 1 for local Redis so your dev data in DB 0 stays safe
if (!process.env.REDIS_URL || process.env.REDIS_URL === "redis://localhost:6379") {
    process.env.REDIS_URL = "redis://localhost:6379/1";
}
process.env.HARBOR_SIGNING_SECRET = process.env.HARBOR_SIGNING_SECRET || "harbor-test-secret";

// 1. Verify these import paths match your folder layout
const { redis, connectRedis } = require("../src/config/redis");
const app = require("../src/app");
const { processJob } = require("../src/workers/worker");
const { moveDueJobs } = require("../src/services/scheduler");
const { recoverJobs } = require("../src/services/recovery");

// 2. Verify this matches your DLQ retry route in Express
const dlqRetryPath = (jobId) => `/jobs/${jobId}/retry`;

let apiServer;
let apiBaseUrl;
let receiverServer;
let receiverUrl;

let nextResponseStatus = 200;
let receivedRequests = [];
let onWebhookRequest = null;

async function fetchJob(jobId) {
    const res = await fetch(`${apiBaseUrl}/jobs/${jobId}`);
    const data = await res.json();
    return data.job;
}

before(async () => {
    console.log("Connecting to Redis for integration tests...");
    await connectRedis();

    // Start Harbor API on a random available port
    await new Promise((resolve) => {
        apiServer = app.listen(0, () => {
            apiBaseUrl = `http://127.0.0.1:${apiServer.address().port}`;
            resolve();
        });
    });

    // Start an in-process mock webhook receiver on a random available port
    await new Promise((resolve) => {
        receiverServer = http.createServer((req, res) => {
            let rawBody = "";
            req.on("data", (chunk) => {
                rawBody += chunk;
            });
            req.on("end", async () => {
                receivedRequests.push({
                    method: req.method,
                    headers: req.headers,
                    rawBody,
                });
                if (onWebhookRequest) {
                    await onWebhookRequest();
                }
                res.writeHead(nextResponseStatus, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: nextResponseStatus < 400 }));
            });
        });

        receiverServer.listen(0, () => {
            receiverUrl = `http://127.0.0.1:${receiverServer.address().port}/webhook`;
            resolve();
        });
    });

    console.log(`Test API ready at ${apiBaseUrl} | Mock receiver at ${receiverUrl}`);
});

beforeEach(async () => {
    await redis.flushDb();
    nextResponseStatus = 200;
    receivedRequests = [];
    onWebhookRequest = null;
});

after(async () => {
    if (apiServer) apiServer.close();
    if (receiverServer) receiverServer.close();
    await redis.quit();
});

describe("Harbor Integration Suite", () => {
    it("1. deduplicates jobs submitted with the same idempotencyKey", async () => {
        const body = {
            url: receiverUrl,
            method: "POST",
            idempotencyKey: "invoice-2026-001",
            payload: { invoiceId: "001", amount: 1500 },
        };

        const res1 = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(body),
        });
        assert.equal(res1.status, 201);
        const job1 = await res1.json();

        const res2 = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(body),
        });
        const job2 = await res2.json();

        assert.equal(job1.jobId, job2.jobId);

        const stats = await (await fetch(`${apiBaseUrl}/stats`)).json();
        assert.equal(Number(stats.queues.waiting), 1);
    });

  it("2. delivers webhook with valid HMAC-SHA256 signature and Harbor headers", async () => {
        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                payload: { event: "user.signup", userId: 42 },
            }),
        });
        const { jobId } = await createRes.json();

        await processJob();

        assert.equal(receivedRequests.length, 1);
        const delivered = receivedRequests[0];

        assert.equal(delivered.headers["x-harbor-job-id"], jobId);
        assert.equal(delivered.headers["x-harbor-attempt"], "1");

        const timestamp = delivered.headers["x-harbor-timestamp"];
        assert.ok(timestamp, "Expected X-Harbor-Timestamp header");

        const expectedSig = createHmac("sha256", process.env.HARBOR_SIGNING_SECRET)
            .update(`${timestamp}.${delivered.rawBody}`)
            .digest("hex");

        assert.equal(delivered.headers["x-harbor-signature"], `sha256=${expectedSig}`);

        const job = await fetchJob(jobId);
        assert.equal(job.status, "completed");
        assert.equal(Number(job.lastAttemptStatusCode), 200);
    });

    it("3. routes permanent 4xx failures straight to the DLQ without retrying", async () => {
        nextResponseStatus = 400;

        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                maxAttempts: 4,
                payload: { invalid: true },
            }),
        });
        const { jobId } = await createRes.json();

        await processJob();

        const job = await fetchJob(jobId);
        assert.equal(job.status, "dead");
        assert.equal(Number(job.attempts), 1);
        assert.equal(Number(job.lastAttemptStatusCode), 400);

        const stats = await (await fetch(`${apiBaseUrl}/stats`)).json();
        assert.equal(Number(stats.queues.dead), 1);
        assert.equal(Number(stats.queues.delayed), 0);
    });

    it("4. retries transient 5xx failures via delayed queue and completes on recovery", async () => {
        nextResponseStatus = 500;

        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                maxAttempts: 3,
                payload: { event: "payment.retry" },
            }),
        });
        const { jobId } = await createRes.json();

        // Attempt 1 fails with 500 -> scheduled in delayed sorted set
        await processJob();
        let job = await fetchJob(jobId);
        assert.equal(job.status, "delayed");
        assert.equal(Number(job.attempts), 1);

        // Fast-forward delayed score in Redis so moveDueJobs() promotes it immediately
        await redis.zAdd("harbor:queue:delayed", { score: Date.now() - 10, value: jobId });
        await moveDueJobs();

        // Receiver recovers -> Attempt 2 succeeds
        nextResponseStatus = 200;
        await processJob();

        job = await fetchJob(jobId);
        assert.equal(job.status, "completed");
        assert.equal(Number(job.attempts), 2);
        assert.equal(Number(job.lastAttemptStatusCode), 200);
    });

    it("5. replays a dead job from the DLQ back to waiting and delivers it", async () => {
        nextResponseStatus = 400;

        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                payload: { event: "dlq.replay" },
            }),
        });
        const { jobId } = await createRes.json();

        await processJob(); // Moves to dead

        nextResponseStatus = 200;
        const retryRes = await fetch(`${apiBaseUrl}${dlqRetryPath(jobId)}`, {
            method: "POST",
        });
        assert.equal(retryRes.status, 200);

        await processJob(); // Delivers replayed job

        const job = await fetchJob(jobId);
        assert.equal(job.status, "completed");
    });

    it("6. claims and delivers 30 jobs across 3 concurrent workers with zero duplicates", async () => {
        const totalJobs = 30;
        const workerCount = 3;

        // Enqueue 30 jobs
        const enqueuePromises = Array.from({ length: totalJobs }, (_, i) =>
            fetch(`${apiBaseUrl}/jobs`, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    url: receiverUrl,
                    method: "POST",
                    payload: { index: i },
                }),
            })
        );
        await Promise.all(enqueuePromises);

        // Run 3 concurrent worker loops until queue is empty
        const workers = Array.from({ length: workerCount }, async () => {
            while (true) {
                const didWork = await processJob();
                if (!didWork) break;
            }
        });
        await Promise.all(workers);

        // Verify all 30 were delivered exactly once
        assert.equal(receivedRequests.length, totalJobs);
        const deliveredJobIds = receivedRequests.map((r) => r.headers["x-harbor-job-id"]);
        assert.equal(new Set(deliveredJobIds).size, totalJobs);

        const stats = await (await fetch(`${apiBaseUrl}/stats`)).json();
        assert.equal(Number(stats.queues.waiting), 0);
        assert.equal(Number(stats.queues.processing), 0);
    });

    it("7. skips idempotency tracking when omitted and rejects mismatched key reuse with 409", async () => {
        const payload = { event: "order.created", orderId: 101 };

        const res1 = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ url: receiverUrl, payload }),
        });
        const res2 = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ url: receiverUrl, payload }),
        });

        assert.equal(res1.status, 201);
        assert.equal(res2.status, 201);

        const job1 = await res1.json();
        const job2 = await res2.json();
        assert.notEqual(job1.jobId, job2.jobId);

        const idempotencyKeys = await redis.keys("harbor:idempotency:*");
        assert.equal(idempotencyKeys.length, 0);

        const keyedRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                payload,
                idempotencyKey: "order-101",
            }),
        });
        assert.equal(keyedRes.status, 201);

        const replayRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                payload,
                idempotencyKey: "order-101",
            }),
        });
        assert.equal(replayRes.status, 200);

        const conflictRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                payload: { event: "order.created", orderId: 999 },
                idempotencyKey: "order-101",
            }),
        });
        assert.equal(conflictRes.status, 409);
    });

    it("8. assigns fixed timeoutMs + 10000ms lease without heartbeat and cleans up on completion", async () => {
        const timeoutMs = 2500;
        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                timeoutMs,
                payload: { event: "lease.check" },
            }),
        });
        const { jobId } = await createRes.json();

        let markRequestArrived;
        const requestArrived = new Promise((resolve) => {
            markRequestArrived = resolve;
        });
        let releaseWebhook;
        const webhookReleased = new Promise((resolve) => {
            releaseWebhook = resolve;
        });

        onWebhookRequest = async () => {
            markRequestArrived();
            await webhookReleased;
        };

        const beforeClaim = Date.now();
        const workerPromise = processJob();
        await requestArrived;
        const afterClaim = Date.now();

        const leaseScore = await redis.zScore("harbor:queue:leases", jobId);
        assert.ok(leaseScore !== null, "Expected active lease in harbor:queue:leases");
        assert.ok(
            leaseScore >= beforeClaim + timeoutMs + 10000 &&
                leaseScore <= afterClaim + timeoutMs + 10000,
            `Expected fixed lease around now + ${timeoutMs} + 10000, got ${leaseScore}`
        );

        releaseWebhook();
        await workerPromise;

        const leaseAfter = await redis.zScore("harbor:queue:leases", jobId);
        assert.equal(leaseAfter, null);
        const job = await fetchJob(jobId);
        assert.equal(job.status, "completed");
    });

    it("9. recovers expired leases and fences out the stale worker", async () => {
        const createRes = await fetch(`${apiBaseUrl}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url: receiverUrl,
                method: "POST",
                timeoutMs: 2000,
                payload: { event: "lease.recover" },
            }),
        });
        const { jobId } = await createRes.json();

        let markRequestArrived;
        const requestArrived = new Promise((resolve) => {
            markRequestArrived = resolve;
        });
        let releaseWebhook;
        const webhookReleased = new Promise((resolve) => {
            releaseWebhook = resolve;
        });

        onWebhookRequest = async () => {
            markRequestArrived();
            await webhookReleased;
        };

        const staleWorker = processJob();
        try {
            await requestArrived;

            // Force lease expiration and run recovery while stale worker is still in flight
            await redis.zAdd("harbor:queue:leases", { score: Date.now() - 10, value: jobId });
            await recoverJobs();

            const recoveredJob = await fetchJob(jobId);
            assert.equal(recoveredJob.status, "waiting");
            assert.equal(Number(recoveredJob.attempts), 2);
            assert.equal(recoveredJob.ownershipToken, undefined);
        } finally {
            // Release stale worker; its completion/cleanup must be fenced out
            releaseWebhook();
            await staleWorker;
        }

        const afterStaleWorker = await fetchJob(jobId);
        assert.equal(afterStaleWorker.status, "waiting");

        // Fresh worker picks up and completes the recovered job
        onWebhookRequest = null;
        await processJob();
        const finalJob = await fetchJob(jobId);
        assert.equal(finalJob.status, "completed");
        assert.equal(Number(finalJob.attempts), 3);
    });
});