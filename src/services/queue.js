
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
async function addJob(
    projectId,
    name,
    data,
    idempotencyKey = randomUUID()
) {
    try {
        const jobId = randomUUID();

        const requestHash = createHash("sha256")
            .update(JSON.stringify({ name, data }))
            .digest("hex");

        const result = await redis.eval(createJobScript, {
            keys: [
                `harbor:project:${projectId}:idempotency:${idempotencyKey}`,
                `harbor:job:${jobId}`,
                "harbor:queue:waiting"
            ],
            arguments: [
                jobId,
                name,
                JSON.stringify(data),
                Date.now().toString(),
                idempotencyKey,
                requestHash,
                projectId
            ]
        });

        if (result === "CONFLICT") {
            const error = new Error(
                "Idempotency key reused with different request data"
            );

            error.statusCode = 409;
            throw error;
        }

        return result;

    } catch (error) {
        console.error("Error adding job:", error);
        throw error;
    }
}

// Retrieve a job belonging to a project
async function getJob(jobId, projectId) {
    try {
        const job = await redis.hGetAll(`harbor:job:${jobId}`);

        if (Object.keys(job).length === 0) {
            return null;
        }

        if (job.projectId !== projectId) {
            return null;
        }

        return {
            ...job,
            data: JSON.parse(job.data),
            attempts: Number(job.attempts),
            maxAttempts: Number(job.maxAttempts),
            createdAt: Number(job.createdAt)
        };

    } catch (error) {
        console.error("Error retrieving job:", error);
        throw error;
    }
}

// Retrieve dead jobs belonging to a project
async function getDeadJobs(projectId) {
    try {
        const jobIds = await redis.lRange(
            "harbor:queue:dead",
            0,
            -1
        );

        const jobs = await Promise.all(
            jobIds.map(jobId => getJob(jobId, projectId))
        );

        return jobs.filter(Boolean);

    } catch (error) {
        console.error("Error retrieving dead jobs:", error);
        throw error;
    }
}

// Retry a dead job belonging to a project
async function retryDeadJob(jobId, projectId) {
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
            arguments: [jobId, projectId]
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
