
const express = require("express");
const router = express.Router();

const {
    addJob,
    getJob,
    getDeadJobs,
    retryDeadJob
} = require("../services/queue");

// Submit a new job
const ALLOWED_METHODS = new Set(["POST", "PUT", "PATCH"]);

router.post("/", async (req, res) => {
    try {
        const {
            url,
            payload,
            method = "POST",
            headers = {},
            timeoutMs = 5000,
            idempotencyKey
        } = req.body || {};

        // 1. Validate URL
        let parsedUrl;
        try {
            parsedUrl = new URL(url);
        } catch {
            return res.status(400).json({ error: "A valid url is required" });
        }
        if (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:") {
            return res.status(400).json({ error: "URL must use http or https" });
        }

        // 2. Validate payload
        if (payload === undefined || payload === null) {
            return res.status(400).json({ error: "payload is required" });
        }

        // 3. Validate method, headers, timeoutMs
        const normalizedMethod = String(method).toUpperCase();
        if (!ALLOWED_METHODS.has(normalizedMethod)) {
            return res.status(400).json({ error: "method must be POST, PUT, or PATCH" });
        }

        if (typeof headers !== "object" || Array.isArray(headers) || headers === null) {
            return res.status(400).json({ error: "headers must be a plain object" });
        }

        if (typeof timeoutMs !== "number" || timeoutMs < 100 || timeoutMs > 30000) {
            return res.status(400).json({ error: "timeoutMs must be a number between 100 and 30000" });
        }

        if (
            idempotencyKey !== undefined &&
            idempotencyKey !== null &&
            typeof idempotencyKey !== "string"
        ) {
            return res.status(400).json({ error: "idempotencyKey must be a string" });
        }

        const { jobId, created } = await addJob(
            {
                url: parsedUrl.toString(),
                method: normalizedMethod,
                headers,
                payload,
                timeoutMs
            },
            idempotencyKey
        );

        res.status(created ? 201 : 200).json({
            jobId,
            status: "waiting"
        });

    } catch (error) {
        if (error.statusCode === 409) {
            return res.status(409).json({
                error: error.message
            });
        }

        console.error("Job creation error:", error);

        res.status(500).json({
            error: "Failed to create job"
        });
    }
});

// Get dead jobs
router.get("/dead", async (req, res) => {
    try {
        const jobs = await getDeadJobs();

        res.status(200).json({
            count: jobs.length,
            jobs
        });

    } catch (error) {
        console.error("Dead jobs retrieval error:", error);

        res.status(500).json({
            error: "Failed to retrieve dead jobs"
        });
    }
});

// Get a specific job
router.get("/:jobId", async (req, res) => {
    try {
        const job = await getJob(req.params.jobId);

        if (!job) {
            return res.status(404).json({
                error: "Job not found"
            });
        }

        res.status(200).json({ job });

    } catch (error) {
        console.error("Job retrieval error:", error);

        res.status(500).json({
            error: "Failed to retrieve job"
        });
    }
});

// Retry a dead job
router.post("/:jobId/retry", async (req, res) => {
    try {
        const success = await retryDeadJob(req.params.jobId);

        if (!success) {
            return res.status(404).json({
                error: "Job not found or not eligible for retry"
            });
        }

        res.status(200).json({
            message: "Job moved back to waiting queue",
            jobId: req.params.jobId,
            status: "waiting"
        });

    } catch (error) {
        console.error("Job retry error:", error);

        res.status(500).json({
            error: "Failed to retry job"
        });
    }
});

module.exports = router;
