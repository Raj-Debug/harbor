
const { randomUUID, createHash } = require("crypto");
const fs = require("fs");
const path = require("path");

const { redis } = require("../config/redis");

const createJobScript = fs.readFileSync(
    path.join(__dirname, "scripts/createJob.lua"),
    "utf8"
);

const retryDeadJobScript = fs.readFileSync(
    path.join(__dirname, "scripts/retryDeadJob.lua"),
    "utf8"
);

// Create a new job
// Create a new job
async function addJob(
    { url, method, headers, payload, timeoutMs },
    idempotencyKey = randomUUID()
) {
    try {
        const jobId = randomUUID();

        const requestHash = createHash("sha256")
            .update(JSON.stringify({ url, method, headers, payload, timeoutMs }))
            .digest("hex");

        const result = await redis.eval(createJobScript, {
            keys: [
                `harbor:idempotency:${idempotencyKey}`,
                `harbor:job:${jobId}`,
                "harbor:queue:waiting"
            ],
            arguments: [
                jobId,
                url,
                method,
                JSON.stringify(headers),
                JSON.stringify(payload),
                String(timeoutMs),
                Date.now().toString(),
                idempotencyKey,
                requestHash
            ]
        });

        if (result === "CONFLICT") {
            const error = new Error(
                "Idempotency key reused with different request data"
            );

            error.statusCode = 409;
            throw error;
        }

        const [createdJobId, created] = result;

        return {
            jobId: createdJobId,
            created: created === "1"
        };

    } catch (error) {
        console.error("Error adding job:", error);
        throw error;
    }
}

// Retrieve a job
async function getJob(jobId) {
    try {
        const job = await redis.hGetAll(`harbor:job:${jobId}`);

        if (Object.keys(job).length === 0) {
            return null;
        }

        return {
            ...job,
            headers: job.headers ? JSON.parse(job.headers) : {},
            payload: job.payload ? JSON.parse(job.payload) : null,
            timeoutMs: job.timeoutMs ? Number(job.timeoutMs) : 5000,
            attempts: Number(job.attempts),
            maxAttempts: Number(job.maxAttempts),
            createdAt: Number(job.createdAt)
        };

    } catch (error) {
        console.error("Error retrieving job:", error);
        throw error;
    }
}

// Retrieve dead jobs
async function getDeadJobs() {
    try {
        const jobIds = await redis.lRange(
            "harbor:queue:dead",
            0,
            -1
        );

        const jobs = await Promise.all(
            jobIds.map(jobId => getJob(jobId))
        );

        return jobs.filter(Boolean);

    } catch (error) {
        console.error("Error retrieving dead jobs:", error);
        throw error;
    }
}

// Retry a dead job
async function retryDeadJob(jobId) {
    try {
        const result = await redis.eval(retryDeadJobScript, {
            keys: [
                "harbor:queue:dead",
                `harbor:job:${jobId}`,
                "harbor:queue:waiting",
                "harbor:queue:delayed",
                "harbor:queue:processing",
                "harbor:queue:leases"
            ],
            arguments: [jobId]
        });

        return result === 1;

    } catch (error) {
        console.error("Error retrying dead job:", error);
        throw error;
    }
}

module.exports = {
    addJob,
    getJob,
    getDeadJobs,
    retryDeadJob
};
