
const redis = require("../config/redis").redis;
const fs = require("fs");
const path = require("path");

const { recoverJobs } = require("./recovery");

const promoteJobScript = fs.readFileSync(
    path.join(__dirname, "scripts/promoteJob.lua"),
    "utf8"
);

async function moveDueJobs() {
    const dueJobs = await redis.zRangeByScore(
        "harbor:queue:delayed",
        0,
        Date.now()
    );

    for (const jobId of dueJobs) {
        await redis.eval(promoteJobScript, {
            keys: [
                "harbor:queue:delayed",
                "harbor:queue:waiting",
                `harbor:job:${jobId}`
            ],
            arguments: [
                jobId,
                Date.now().toString()
            ]
        });
    }
}

async function startScheduler(shouldStop = () => false) {
    console.log("Harbor scheduler started");

    while (!shouldStop()) {
        try {
            await moveDueJobs();
            await recoverJobs();
        } catch (error) {
            if (!shouldStop()) {
                console.error("Scheduler error:", error);
            }
        }

        if (!shouldStop()) {
            await new Promise((resolve) => setTimeout(resolve, 1000));
        }
    }

    console.log("Scheduler stopped cleanly.");
}
module.exports = {
    moveDueJobs,
    startScheduler
};
