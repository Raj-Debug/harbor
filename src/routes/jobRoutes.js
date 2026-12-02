
const express = require("express");
const router = express.Router();

const apiKeyAuth = require("../middleware/apiKeyAuth");

const {
    addJob,
    getJob,
    getDeadJobs,
    retryDeadJob
} = require("../services/queue");

router.use(apiKeyAuth);

// Submit a new job
router.post("/", async (req, res) => {
    try {
        const { name, data, idempotencyKey } = req.body || {};

        if (typeof name !== "string" || name.trim().length === 0 || data === undefined || data === null) {
            return res.status(400).json({
                error: "Job name and data are required"
            });
        }

        const jobId = await addJob(
            req.projectId,
            name,
            data,
            idempotencyKey
        );

        res.status(201).json({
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

// Get this project's dead jobs
router.get("/dead", async (req, res) => {
    try {
        const jobs = await getDeadJobs(req.projectId);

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
        const job = await getJob(
            req.params.jobId,
            req.projectId
        );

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
        const success = await retryDeadJob(
            req.params.jobId,
            req.projectId
        );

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
