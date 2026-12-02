
const { randomUUID } = require("crypto");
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

        // 5. Find the appropriate handler
        const handler = handlers[job.name];

        if (!handler) {
            throw new Error(`Unknown job type: ${job.name}`);
        }

        // 6. Execute the handler
        await handler(JSON.parse(job.data), {
            jobId,
            idempotencyKey: job.idempotencyKey
        });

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
                "completedAt", ARGV[2]
            )

            return 1
            `,
            {
                keys: [`harbor:job:${jobId}`],
                arguments: [
                    ownershipToken,
                    Date.now().toString()
                ]
            }
        );

        if (completionResult === 0) {
            console.log(`Lost ownership of job: ${jobId}`);
        } else {
            console.log(`Job completed: ${jobId}`);
        }

    } catch (error) {
        // 8. Schedule retry or mark permanently failed
        const delay = 1000 * (2 ** (attempts - 1));
        const maxAttempts = Number(job.maxAttempts);
        const retryAt = Date.now() + delay;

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

            if tonumber(ARGV[2]) < tonumber(ARGV[3]) then
                redis.call(
                    "HSET",
                    KEYS[1],
                    "status", "delayed",
                    "attempts", ARGV[2],
                    "failedReason", ARGV[5]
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
                "status", "failed",
                "attempts", ARGV[2],
                "failedReason", ARGV[5],
                "deadAt", ARGV[7]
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
                    Date.now().toString()
                ]
            }
        );

        if (failureResult === 0) {
            console.log(`Lost ownership of job: ${jobId}`);
        } else if (failureResult === 1) {
            console.log(`Job scheduled for retry: ${jobId}`);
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
