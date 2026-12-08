
const { randomUUID } = require("crypto");
const { randomUUID, createHmac } = require("crypto");
const redis = require("../config/redis").redis;
const handlers = require("../handlers");

const fs = require("fs");
const path = require("path");

const claimJobScript = fs.readFileSync(
    path.join(__dirname, "../services/scripts/claimJob.lua"),
    "utf8"
);

// Renew the lease every 10 seconds
function startLeaseHeartbeat(jobId, ownershipToken) {
    const timer = setInterval(async () => {
        try {
            await redis.eval(
                `
                local currentToken = redis.call(
                    "HGET",
                    KEYS[1],
                    "ownershipToken"
                )

                if currentToken ~= ARGV[1] then
                    return 0
                end

                redis.call(
                    "ZADD",
                    KEYS[2],
                    ARGV[2],
                    ARGV[3]
                )

                return 1
                `,
                {
                    keys: [
                        `harbor:job:${jobId}`,
                        "harbor:queue:leases"
                    ],
                    arguments: [
                        ownershipToken,
                        (Date.now() + 30000).toString(),
                        jobId
                    ]
                }
            );
        } catch (error) {
            console.error("Heartbeat error:", error.message);
        }
    }, 10000);

    return timer;
}

async function processJob() {
    // 1. Atomically claim a job
    const ownershipToken = randomUUID();

    const jobId = await redis.eval(claimJobScript, {
        keys: [
            "harbor:queue:waiting",
            "harbor:queue:processing",
            "harbor:queue:leases"
        ],
        arguments: [
            ownershipToken,
            (Date.now() + 30000).toString()
        ]
    });

    if (!jobId) {
        console.log("No jobs available");
        return false;
    }

    console.log(`Claimed job: ${jobId}`);

    const job = await redis.hGetAll(`harbor:job:${jobId}`);
    let attempts = Number(job.attempts);
    let heartbeatTimer;

     let startTime = Date.now();

    try {
        // 2. Validate job data
        if (Object.keys(job).length === 0) {
            throw new Error("Job data not found");
        }

        // 3. Start lease heartbeat
        heartbeatTimer = startLeaseHeartbeat(jobId, ownershipToken);

        // 4. Verify ownership and increment attempts atomically before any
        // failure-prone job processing, including handler lookup.
        const attemptResult = await redis.eval(
            `
            local currentToken = redis.call(
                "HGET",
                KEYS[1],
                "ownershipToken"
            )

            if currentToken ~= ARGV[1] then
                return 0
            end

            return redis.call(
                "HINCRBY",
                KEYS[1],
                "attempts",
                1
            )
            `,
            {
                keys: [`harbor:job:${jobId}`],
                arguments: [ownershipToken]
            }
        );

        if (attemptResult === 0) {
            console.log(`Lost ownership of job: ${jobId}`);
            return false;
        }


        attempts = attemptResult;

        const url = job.url;
        const method = job.method;
        const headers = job.headers ? JSON.parse(job.headers) : {};
        const payload = job.payload ? JSON.parse(job.payload) : null;
        const timeoutMs = job.timeoutMs ? Number(job.timeoutMs) : 5000;

        // 1. Serialize once so the exact string we sign is the exact string we send
        const rawBody = payload ? JSON.stringify(payload) : "";
        const timestamp = Date.now().toString();
        const signingSecret = job.signingSecret || process.env.HARBOR_SIGNING_SECRET || "harbor-dev-secret";

        // 2. Compute HMAC-SHA256 over "<timestamp>.<rawBody>"
        const signature = createHmac("sha256", signingSecret)
            .update(`${timestamp}.${rawBody}`)
            .digest("hex");

        startTime = Date.now();
        const res = await fetch(url, {
            method,
            headers: {
                "Content-Type": "application/json",
                ...headers,
                // Place Harbor headers AFTER custom headers so user headers cannot spoof them
                "X-Harbor-Job-Id": jobId,
                "X-Harbor-Attempt": attempts.toString(),
                "X-Harbor-Timestamp": timestamp,
                "X-Harbor-Signature": `sha256=${signature}`,
            },
            body: payload ? rawBody : undefined,
            signal: AbortSignal.timeout(timeoutMs),
        });


if (!res.ok) {
    const err = new Error(`HTTP request failed with status ${res.status}`);
    err.statusCode = res.status;
    throw err;
}

       const lastAttemptDuration = Date.now() - startTime;
       const lastAttemptStatusCode = res.status;
       const lastAttemptedAt = startTime;
       const lasterror = "";

        // 7. Verify ownership and mark job completed
        const completionResult = await redis.eval(
            `
            local currentToken = redis.call(
                "HGET",
                KEYS[1],
                "ownershipToken"
            )

            if currentToken ~= ARGV[1] then
                return 0
            end

            redis.call(
                "HSET",
                KEYS[1],
                "status", "completed",
                "completedAt", ARGV[2],
                "lastAttemptDuration", ARGV[3],
                "lastAttemptStatusCode", ARGV[4],
                "lastAttemptedAt", ARGV[5],
                "lastError", ARGV[6]
            )

            return 1
            `,
            {
                keys: [`harbor:job:${jobId}`],
                arguments: [
                    ownershipToken,
                    Date.now().toString(),
                    lastAttemptDuration.toString(),
                    lastAttemptStatusCode.toString(),
                    lastAttemptedAt.toString(),
                    lasterror,

                ]
            }
        );

        if (completionResult === 0) {
            console.log(`Lost ownership of job: ${jobId}`);
        } else {
            console.log(`Job completed: ${jobId}`);
        }
        // 8. Schedule retry or mark permanently failed
        } catch (error) {
    console.log("DEBUG CATCH:", error.message, "statusCode =", error.statusCode);

        const now = Date.now();
        const baseDelay = 1000 * (2 ** (attempts - 1));
        const delay = Math.floor(baseDelay * (0.5 + Math.random() * 0.5)); // equal jitter
        const maxAttempts = Number(job.maxAttempts);
        const retryAt = now + delay;

        const lastAttemptedAt = startTime;
        const lastStatusCode = error.statusCode ?? null;
        const lastAttemptDuration = now - startTime;

        const isRetryable =
            lastStatusCode >= 500 ||
            lastStatusCode === 429 ||
            lastStatusCode === 408 ||
            (lastStatusCode === null && error?.code !== "ERR_INVALID_URL");

        const failureResult = await redis.eval(
            `
            local currentToken = redis.call(
                "HGET",
                KEYS[1],
                "ownershipToken"
            )

            if currentToken ~= ARGV[1] then
                return 0
            end

            if ARGV[10] == "true" and tonumber(ARGV[2]) < tonumber(ARGV[3]) then
                redis.call(
                    "HSET",
                    KEYS[1],
                    "status", "delayed",
                    "attempts", ARGV[2],
                    "failedReason", ARGV[5],
                    "lastAttemptedAt", ARGV[7],
                    "lastAttemptDuration", ARGV[8],
                    "lastAttemptStatusCode", ARGV[9]
                )

                redis.call(
                    "ZADD",
                    KEYS[2],
                    ARGV[4],
                    ARGV[6]
                )

                return 1
            end

            redis.call(
                "HSET",
                KEYS[1],
                "status", "dead",
                "attempts", ARGV[2],
                "failedReason", ARGV[5],
                "deadAt", ARGV[11],
                "lastAttemptedAt", ARGV[7],
                "lastAttemptDuration", ARGV[8],
                "lastAttemptStatusCode", ARGV[9]
            )
            redis.call("RPUSH", KEYS[3], ARGV[6])
            return 2
            `,
            {
                keys: [
                    `harbor:job:${jobId}`,
                    "harbor:queue:delayed",
                    "harbor:queue:dead"
                ],
                arguments: [
                    ownershipToken,
                    attempts.toString(),
                    maxAttempts.toString(),
                    retryAt.toString(),
                    error.message,
                    jobId,
                    lastAttemptedAt.toString(),
                    lastAttemptDuration.toString(),
                    lastStatusCode !== null ? lastStatusCode.toString() : "null",
                    isRetryable.toString(),
                    now.toString()
                ]
            }
        );

        if (failureResult === 0) {
            console.log(`Lost ownership of job: ${jobId}`);
        } else if (failureResult === 1) {
            console.log(`Job scheduled for retry in ${delay}ms: ${jobId}`);
        } else {
            console.error(`Job permanently failed: ${jobId}`);
        }
    } finally {
        // 9. Stop heartbeat
        clearInterval(heartbeatTimer);

        // 10. Clean up only if we still own the job
        await redis.eval(
            `
            local currentToken = redis.call(
                "HGET",
                KEYS[1],
                "ownershipToken"
            )

            if currentToken ~= ARGV[1] then
                return 0
            end

            redis.call("LREM", KEYS[2], 1, ARGV[2])
            redis.call("ZREM", KEYS[3], ARGV[2])

            return 1
            `,
            {
                keys: [
                    `harbor:job:${jobId}`,
                    "harbor:queue:processing",
                    "harbor:queue:leases"
                ],
                arguments: [ownershipToken, jobId]
            }
        );
    }

    return true;
}

module.exports = { processJob };
