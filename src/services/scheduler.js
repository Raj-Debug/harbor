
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

async function startScheduler() {
    console.log("Harbor scheduler started");

    while (true) {
        try {
            await moveDueJobs();
           await recoverJobs();
        } catch (error) {
            console.error("Scheduler error:", error);
        }

        await new Promise(resolve => setTimeout(resolve, 1000));
    }
}

module.exports = {
    moveDueJobs,
    startScheduler
};
