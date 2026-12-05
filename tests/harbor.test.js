const { describe, it, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");

// Adjust these two paths to match your project structure
const { redis, connectRedis } = require("../src/config/redis");
const { recoverJobs } = require("../src/services/recovery");

const BASE_URL = process.env.BASE_URL || "http://localhost:3000";

async function clearHarborKeys() {
    const keys = await redis.keys("harbor:*");
    if (keys.length > 0) {
        await redis.del(keys);
    }
}

describe("Harbor Integration Tests", () => {
    before(async () => {
        if (!redis.isOpen) await connectRedis();
    });

    beforeEach(async () => {
        await clearHarborKeys();
    });

    after(async () => {
        await clearHarborKeys();
        await redis.quit();
    });

    it("handles idempotency: 201 on create, 200 on replay, 409 on conflict", async () => {
        const key = `idem-${Date.now()}`;
        const payload = {
            name: "email",
            data: { to: "test@example.com" },
            idempotencyKey: key
        };

        // 1. First request -> 201 Created
        const res1 = await fetch(`${BASE_URL}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });
        const body1 = await res1.json();
        assert.equal(res1.status, 201);
        assert.ok(body1.jobId);

        // 2. Exact replay -> 200 OK with same jobId
        const res2 = await fetch(`${BASE_URL}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });
        const body2 = await res2.json();
        assert.equal(res2.status, 200);
        assert.equal(body2.jobId, body1.jobId);

        // 3. Same key, different payload -> 409 Conflict
        const res3 = await fetch(`${BASE_URL}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                ...payload,
                data: { to: "other@example.com" }
            })
        });
        assert.equal(res3.status, 409);
    });

    it("moves a poison-pill job to dead queue after maxAttempts expired leases", async () => {
        const res = await fetch(`${BASE_URL}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                name: "email",
                data: { to: "crash@example.com" },
                idempotencyKey: `crash-${Date.now()}`
            })
        });
        const { jobId } = await res.json();

        // Simulate 3 worker crashes without waiting 30s per lease
        for (let attempt = 1; attempt <= 3; attempt++) {
            await redis.hSet(`harbor:job:${jobId}`, {
                status: "processing",
                ownershipToken: `worker-${attempt}`
            });
            await redis.lRem("harbor:queue:waiting", 0, jobId);
            await redis.rPush("harbor:queue:processing", jobId);
            await redis.zAdd("harbor:queue:leases", {
                score: Date.now() - 1000, // already expired
                value: jobId
            });

            await recoverJobs();
        }

        const job = await redis.hGetAll(`harbor:job:${jobId}`);
        assert.equal(job.status, "dead");
        assert.equal(job.attempts, "3");
        assert.equal(job.ownershipToken, undefined);

        const deadRes = await fetch(`${BASE_URL}/jobs/dead`);
        const deadBody = await deadRes.json();
        assert.equal(deadRes.status, 200);
        assert.equal(deadBody.count, 1);
    });

    it("replays a dead job back to waiting via POST /jobs/:jobId/retry", async () => {
        const res = await fetch(`${BASE_URL}/jobs`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                name: "email",
                data: { to: "retry@example.com" },
                idempotencyKey: `retry-${Date.now()}`
            })
        });
        const { jobId } = await res.json();

        // Put the job directly into dead state
        await redis.lRem("harbor:queue:waiting", 0, jobId);
        await redis.rPush("harbor:queue:dead", jobId);
        await redis.hSet(`harbor:job:${jobId}`, {
            status: "dead",
            attempts: "3"
        });

        const retryRes = await fetch(`${BASE_URL}/jobs/${jobId}/retry`, {
            method: "POST"
        });
        assert.equal(retryRes.status, 200);

        const job = await redis.hGetAll(`harbor:job:${jobId}`);
        assert.equal(job.status, "waiting");

        const waiting = await redis.lRange("harbor:queue:waiting", 0, -1);
        assert.ok(waiting.includes(jobId));
    });
});