import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
const { spawn } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");

const testRedisUrl = process.env.HARBOR_TEST_REDIS_URL;
if (
    !testRedisUrl ||
    process.env.HARBOR_TEST_REDIS_GUARD?.startsWith("harbor-test-redis-") !== true ||
    process.env.REDIS_URL !== testRedisUrl ||
    new URL(testRedisUrl).hostname !== "127.0.0.1"
) {
    throw new Error("Run integration tests with npm test so they use isolated Redis.");
}

process.env.REDIS_URL = testRedisUrl;

const app = require("../src/app");
const { redis } = require("../src/config/redis");
const { addJob, getJob, retryDeadJob } = require("../src/services/queue");
const { processJob } = require("../src/workers/worker");
const { recoverJobs } = require("../src/services/recovery");
const { moveDueJobs } = require("../src/services/scheduler");

const queueKeys = [
    "harbor:queue:waiting",
    "harbor:queue:processing",
    "harbor:queue:delayed",
    "harbor:queue:dead",
    "harbor:queue:leases"
];

let server;
let baseUrl;
let ownedKeys = new Set(queueKeys);
const childProcesses = new Set();

function rememberJob(jobId, idempotencyKey) {
    ownedKeys.add(`harbor:job:${jobId}`);
    if (idempotencyKey) {
        ownedKeys.add(`harbor:idempotency:${idempotencyKey}`);
    }
}

async function request(method, route, { headers, body } = {}) {
    const response = await fetch(`${baseUrl}${route}`, {
        method,
        headers: {
            ...(body === undefined ? {} : { "content-type": "application/json" }),
            ...headers
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) })
    });

    const text = await response.text();
    let json;
    try {
        json = text ? JSON.parse(text) : null;
    } catch {
        json = text;
    }

    return { status: response.status, json };
}

async function createApiJob(name, data, idempotencyKey) {
    const result = await request("POST", "/jobs", {
        body: { name, data, idempotencyKey }
    });

    if (result.status === 201) {
        rememberJob(result.json.jobId, idempotencyKey);
    }

    return result;
}

function startChild(scriptPath, extraEnv = {}, nodeOptions = []) {
    const child = spawn(process.execPath, [...nodeOptions, scriptPath], {
        cwd: path.resolve(__dirname, ".."),
        env: {
            ...process.env,
            REDIS_URL: testRedisUrl,
            ...extraEnv
        },
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true
    });

    child.output = "";
    child.errors = "";
    child.stdout.on("data", chunk => { child.output += chunk.toString(); });
    child.stderr.on("data", chunk => { child.errors += chunk.toString(); });
    childProcesses.add(child);
    child.once("exit", () => childProcesses.delete(child));
    return child;
}

function waitForExit(child, timeoutMs = 5000) {
    if (child.stdout.destroyed && child.stderr.destroyed) {
        return Promise.resolve({ code: child.exitCode, signal: child.signalCode });
    }

    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            child.removeListener("close", onClose);
            reject(new Error(`Child process did not exit in ${timeoutMs} ms. ${child.errors}`));
        }, timeoutMs);

        function onClose(code, signal) {
            clearTimeout(timer);
            resolve({ code, signal });
        }

        child.once("close", onClose);
    });
}

async function stopChild(child) {
    if (child.exitCode === null && child.signalCode === null) {
        child.kill();
        await waitForExit(child, 5000).catch(() => {});
    }
    childProcesses.delete(child);
}

async function waitFor(check, { timeoutMs = 5000, intervalMs = 25, message = "Condition timed out" } = {}) {
    const end = Date.now() + timeoutMs;
    let lastError;

    while (Date.now() < end) {
        try {
            const value = await check();
            if (value) return value;
        } catch (error) {
            lastError = error;
        }
        await new Promise(resolve => setTimeout(resolve, intervalMs));
    }

    throw new Error(lastError ? `${message}: ${lastError.message}` : message);
}

async function cleanupOwnedKeys() {
    await Promise.all([...childProcesses].map(stopChild));
    if (ownedKeys.size) {
        await redis.del([...ownedKeys]);
    }
    ownedKeys = new Set(queueKeys);
}

function script(name) {
    return fs.readFileSync(path.resolve(__dirname, `../src/services/scripts/${name}`), "utf8");
}

describe("Harbor end-to-end reliability", () => {
    beforeAll(async () => {
        await redis.connect();
        server = await new Promise(resolve => {
            const listeningServer = app.listen(0, "127.0.0.1", () => resolve(listeningServer));
        });
        baseUrl = `http://127.0.0.1:${server.address().port}`;
    });

    afterEach(async () => {
        await cleanupOwnedKeys();
    });

    afterAll(async () => {
        if (server) {
            await new Promise((resolve, reject) => {
                server.close(error => error ? reject(error) : resolve());
            });
        }
        if (redis.isOpen) await redis.quit();
    });

    it("validates job requests and retrieves jobs", async () => {
        expect((await createApiJob(123, { value: 1 }, "bad-name-type")).status).toBe(400);
        expect((await request("POST", "/jobs", {
            body: { name: "send-email" }
        })).status).toBe(400);
        expect((await request("POST", "/jobs", {
            body: { name: "   ", data: {} }
        })).status).toBe(400);

        const created = await createApiJob("send-email", { to: "owner@example.test" }, "retrieve-job");
        expect(created.status).toBe(201);
        expect(created.json.status).toBe("waiting");

        const read = await request("GET", `/jobs/${created.json.jobId}`);
        expect(read.status).toBe(200);
        expect(read.json.job.status).toBe("waiting");

        expect((await request("GET", "/jobs/not-a-real-job")).status).toBe(404);
    });

    it("makes idempotent submissions atomic and rejects a changed payload", async () => {
        const key = "same-request-key";
        const payload = { to: "same@example.test", subject: "same" };

        const initialQueueLength = await redis.lLen("harbor:queue:waiting");
        const first = await createApiJob("send-email", payload, key);
        const second = await createApiJob("send-email", payload, key);
        expect(first.status).toBe(201);
        expect(second.status).toBe(201);
        expect(second.json.jobId).toBe(first.json.jobId);
        expect(await redis.lLen("harbor:queue:waiting")).toBe(initialQueueLength + 1);

        const conflict = await createApiJob("send-email", { ...payload, subject: "changed" }, key);
        expect(conflict.status).toBe(409);
        expect(await redis.lLen("harbor:queue:waiting")).toBe(initialQueueLength + 1);
    });

    it("executes a registered handler once and cleans processing and lease state", async () => {
        const created = await createApiJob("send-email", {
            to: "worker@example.test",
            subject: "integration"
        }, "worker-success");

        expect(await processJob()).toBe(true);
        const job = await getJob(created.json.jobId);
        expect(job.status).toBe("completed");
        expect(job.attempts).toBe(1);
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(job.jobId);
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).not.toContain(job.jobId);
        expect(await redis.lRange("harbor:queue:dead", 0, -1)).not.toContain(job.jobId);
        expect(await redis.zScore("harbor:queue:delayed", job.jobId)).toBeNull();
        expect(await redis.zScore("harbor:queue:leases", job.jobId)).toBeNull();
    }, 12000);

    it("routes unknown handlers through retry state and rejects duplicate claims", async () => {
        const created = await createApiJob("unregistered-handler", {}, "unknown-handler");

        expect(await processJob()).toBe(true);
        const job = await getJob(created.json.jobId);
        expect(job.status).toBe("delayed");
        expect(job.attempts).toBe(1);
        expect(job.failedReason).toContain("Unknown job type");
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(job.jobId);
        expect(await redis.zScore("harbor:queue:leases", job.jobId)).toBeNull();

        const duplicate = await createApiJob("send-email", { to: "dedupe@example.test" }, "duplicate-claim");
        const jobId = duplicate.json.jobId;
        await redis.rPush("harbor:queue:waiting", "missing-job-hash");
        await redis.rPush("harbor:queue:waiting", jobId);

        const firstClaim = await redis.eval(script("claimJob.lua"), {
            keys: ["harbor:queue:waiting", "harbor:queue:processing", "harbor:queue:leases"],
            arguments: ["test-owner-one", String(Date.now() + 30000)]
        });
        const duplicateClaim = await redis.eval(script("claimJob.lua"), {
            keys: ["harbor:queue:waiting", "harbor:queue:processing", "harbor:queue:leases"],
            arguments: ["test-owner-two", String(Date.now() + 30000)]
        });

        expect(firstClaim).toBe(jobId);
        expect(duplicateClaim).toBeNull();
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).toEqual([jobId]);
        expect(await redis.hGet(`harbor:job:${jobId}`, "ownershipToken")).toBe("test-owner-one");
    }, 45000);

    it("promotes only delayed jobs and cleans duplicate recovery entries", async () => {
        const promoted = await createApiJob("send-email", { to: "due@example.test" }, "promote-status");
        const promotedId = promoted.json.jobId;
        await redis.lRem("harbor:queue:waiting", 0, promotedId);
        await redis.hSet(`harbor:job:${promotedId}`, "status", "completed");
        await redis.zAdd("harbor:queue:delayed", { score: Date.now() - 1, value: promotedId });

        await moveDueJobs();
        expect(await redis.zScore("harbor:queue:delayed", promotedId)).toBeNull();
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).not.toContain(promotedId);
        expect(await redis.hGet(`harbor:job:${promotedId}`, "status")).toBe("completed");

        const due = await createApiJob("send-email", { to: "duplicate-due@example.test" }, "promote-deduplicate");
        const dueId = due.json.jobId;
        await redis.lRem("harbor:queue:waiting", 0, dueId);
        await redis.hSet(`harbor:job:${dueId}`, "status", "delayed");
        await redis.zAdd("harbor:queue:delayed", { score: Date.now() - 1, value: dueId });
        await redis.rPush("harbor:queue:waiting", dueId);
        await moveDueJobs();
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).toEqual([dueId]);
        expect(await redis.hGet(`harbor:job:${dueId}`, "status")).toBe("waiting");
        await redis.lRem("harbor:queue:waiting", 0, dueId);

        const recovered = await createApiJob("send-email", { to: "recover@example.test" }, "recover-duplicates");
        const recoveredId = recovered.json.jobId;
        const recoveryToken = "expired-test-owner";
        await redis.lRem("harbor:queue:waiting", 0, recoveredId);
        await redis.hSet(`harbor:job:${recoveredId}`, {
            status: "processing",
            ownershipToken: recoveryToken
        });
        await redis.rPush("harbor:queue:processing", recoveredId, recoveredId);
        await redis.rPush("harbor:queue:waiting", recoveredId);
        await redis.zAdd("harbor:queue:leases", { score: Date.now() - 1, value: recoveredId });

        await recoverJobs();
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(recoveredId);
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).toEqual([recoveredId]);
        expect(await redis.zScore("harbor:queue:leases", recoveredId)).toBeNull();
        expect(await redis.hGet(`harbor:job:${recoveredId}`, "status")).toBe("waiting");
        expect(await redis.hGet(`harbor:job:${recoveredId}`, "ownershipToken")).toBeNull();

        const staleTerminal = await createApiJob("send-email", { to: "terminal@example.test" }, "terminal-lease");
        const staleTerminalId = staleTerminal.json.jobId;
        await redis.lRem("harbor:queue:waiting", 0, staleTerminalId);
        await redis.hSet(`harbor:job:${staleTerminalId}`, "status", "completed");
        await redis.rPush("harbor:queue:processing", staleTerminalId, staleTerminalId);
        await redis.zAdd("harbor:queue:leases", { score: Date.now() - 1, value: staleTerminalId });
        await recoverJobs();
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(staleTerminalId);
        expect(await redis.zScore("harbor:queue:leases", staleTerminalId)).toBeNull();
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).not.toContain(staleTerminalId);
    });

    it("uses exponential backoff, dead-letters after max attempts, and retries dead jobs", async () => {
        const created = await createApiJob("fail-test", {}, "dead-job");
        const jobId = created.json.jobId;

        await processJob();
        let job = await getJob(jobId);
        expect(job.status).toBe("delayed");
        expect(job.attempts).toBe(1);
        const firstRetryAt = Number(await redis.zScore("harbor:queue:delayed", jobId));
        expect(firstRetryAt - Date.now()).toBeGreaterThan(850);
        expect(firstRetryAt - Date.now()).toBeLessThanOrEqual(1000);

        await waitFor(() => Date.now() > firstRetryAt, { timeoutMs: 2500, message: "First retry time did not arrive" });
        await moveDueJobs();
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).toContain(jobId);
        await processJob();

        job = await getJob(jobId);
        expect(job.status).toBe("delayed");
        expect(job.attempts).toBe(2);
        const secondRetryAt = Number(await redis.zScore("harbor:queue:delayed", jobId));
        expect(secondRetryAt - Date.now()).toBeGreaterThan(1800);
        expect(secondRetryAt - Date.now()).toBeLessThanOrEqual(2000);

        await waitFor(() => Date.now() > secondRetryAt, { timeoutMs: 3500, message: "Second retry time did not arrive" });
        await moveDueJobs();
        await processJob();

        job = await getJob(jobId);
        expect(job.status).toBe("failed");
        expect(job.attempts).toBe(3);
        expect(await redis.lRange("harbor:queue:dead", 0, -1)).toContain(jobId);
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(jobId);
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).not.toContain(jobId);
        expect(await redis.zScore("harbor:queue:delayed", jobId)).toBeNull();
        expect(await redis.zScore("harbor:queue:leases", jobId)).toBeNull();

        const deadJobs = await request("GET", "/jobs/dead");
        expect(deadJobs.status).toBe(200);
        expect(deadJobs.json.count).toBe(1);

        await redis.rPush("harbor:queue:dead", jobId);
        const retried = await request("POST", `/jobs/${jobId}/retry`);
        expect(retried.status).toBe(200);
        expect(await redis.lRange("harbor:queue:dead", 0, -1)).toEqual([]);
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).toEqual([jobId]);

        job = await getJob(jobId);
        expect(job.status).toBe("waiting");
        expect(job.attempts).toBe(0);
        expect(job.failedReason).toBeUndefined();
    });

    it("does not let a stale worker finish or clean up a reclaimed job", async () => {
        const created = await createApiJob("send-email", { to: "stale@example.test" }, "stale-worker");
        const jobId = created.json.jobId;
        const handlers = require("../src/handlers");
        const originalHandler = handlers["send-email"];
        let invocation = 0;
        let failFirst;

        handlers["send-email"] = async () => {
            invocation += 1;
            if (invocation === 1) {
                await new Promise((resolve, reject) => {
                    failFirst = () => reject(new Error("stale worker failed after losing its lease"));
                });
            }
        };

        let stalePromise;
        try {
            stalePromise = processJob();
            await waitFor(() => typeof failFirst === "function", {
                message: "First worker did not begin the handler"
            });
            expect(await redis.hGet(`harbor:job:${jobId}`, "attempts")).toBe("1");
            const staleToken = await redis.hGet(`harbor:job:${jobId}`, "ownershipToken");
            await redis.zAdd("harbor:queue:leases", { score: Date.now() - 1, value: jobId });
            await recoverJobs();
            expect(await redis.hGet(`harbor:job:${jobId}`, "status")).toBe("waiting");

            expect(await processJob()).toBe(true);
            const completedAt = await redis.hGet(`harbor:job:${jobId}`, "completedAt");
            const currentToken = await redis.hGet(`harbor:job:${jobId}`, "ownershipToken");
            expect(currentToken).not.toBe(staleToken);
            expect(await redis.hGet(`harbor:job:${jobId}`, "status")).toBe("completed");

            const failStaleWorker = failFirst;
            failFirst = null;
            failStaleWorker();
            expect(await stalePromise).toBe(true);
            expect(await redis.hGet(`harbor:job:${jobId}`, "status")).toBe("completed");
            expect(await redis.hGet(`harbor:job:${jobId}`, "completedAt")).toBe(completedAt);
            expect(await redis.hGet(`harbor:job:${jobId}`, "ownershipToken")).toBe(currentToken);
            expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(jobId);
            expect(await redis.zScore("harbor:queue:leases", jobId)).toBeNull();
        } finally {
            if (failFirst) failFirst();
            if (stalePromise) await stalePromise.catch(() => {});
            handlers["send-email"] = originalHandler;
        }
    });

    it("recovers after a real child worker process crash and completes on a new worker", async () => {
        const created = await createApiJob("send-email", {
            to: "crash@example.test",
            subject: "crash recovery"
        }, "crash-recovery");
        const jobId = created.json.jobId;

        const workerPath = path.resolve(__dirname, "../src/workers/index.js");
        const preloadPath = path.resolve(__dirname, "fixtures/crash-handler-preload.js");
        const crashingWorker = startChild(workerPath, {}, ["--require", preloadPath]);
        const exit = await waitForExit(crashingWorker, 10000);
        expect(exit.code).toBe(73);
        expect(crashingWorker.output).toContain("CRASH_TEST_HANDLER_ENTERED");

        const processing = await redis.lRange("harbor:queue:processing", 0, -1);
        expect(processing).toContain(jobId);
        expect(await redis.hGet(`harbor:job:${jobId}`, "status")).toBe("processing");
        expect(await redis.hGet(`harbor:job:${jobId}`, "attempts")).toBe("1");

        const leaseExpiry = Number(await redis.zScore("harbor:queue:leases", jobId));
        expect(leaseExpiry).toBeGreaterThan(Date.now());
        await waitFor(() => Date.now() > leaseExpiry + 50, {
            timeoutMs: 35000,
            intervalMs: 100,
            message: "The crashed worker lease did not expire"
        });

        const replacementWorker = startChild(path.resolve(__dirname, "../src/workers/index.js"));
        try {
            await waitFor(async () => (await redis.hGet(`harbor:job:${jobId}`, "status")) === "completed", {
                timeoutMs: 12000,
                intervalMs: 50,
                message: `Replacement worker did not complete the job. ${replacementWorker.errors}`
            });
        } finally {
            await stopChild(replacementWorker);
        }

        const job = await getJob(jobId);
        expect(job.status).toBe("completed");
        expect(job.attempts).toBe(2);
        expect(await redis.lRange("harbor:queue:processing", 0, -1)).not.toContain(jobId);
        expect(await redis.lRange("harbor:queue:waiting", 0, -1)).not.toContain(jobId);
        expect(await redis.lRange("harbor:queue:dead", 0, -1)).not.toContain(jobId);
        expect(await redis.zScore("harbor:queue:delayed", jobId)).toBeNull();
        expect(await redis.zScore("harbor:queue:leases", jobId)).toBeNull();
    });
});
