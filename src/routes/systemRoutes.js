const express = require("express");
const router = express.Router();
const { redis } = require("../config/redis");

router.get("/health", async (req, res) => {
    try {
        await redis.ping();
        res.status(200).json({ status: "ok", redis: "connected" });
    } catch (error) {
        res.status(503).json({ status: "degraded", redis: "disconnected" });
    }
});

// GET /stats — live queue depths across all states
router.get("/stats", async (req, res) => {
    try {
        const [waiting, processing, delayed, dead] = await Promise.all([
            redis.lLen("harbor:queue:waiting"),
            redis.lLen("harbor:queue:processing"),
            redis.zCard("harbor:queue:delayed"),
            redis.lLen("harbor:queue:dead"),
        ]);

        res.status(200).json({
            queues: {
                waiting,
                processing,
                delayed,
                dead,
            },
        });
    } catch (error) {
        console.error("Stats error:", error);
        res.status(500).json({ error: "Failed to fetch queue stats" });
    }
});

module.exports = router;