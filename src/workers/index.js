require("dotenv").config();

const { redis, connectRedis } = require("../config/redis");
const { processJob } = require("./worker");
const { startScheduler } = require("../services/scheduler");

const concurrency = 3;
const runningJobs = new Set();
let isShuttingDown = false;
let schedulerPromise = null;

function startTrackedJob() {
    let jobPromise;

    jobPromise = processJob().finally(() => {
        runningJobs.delete(jobPromise);
    });

    runningJobs.add(jobPromise);
    console.log("Running jobs:", runningJobs.size);
}

async function startWorker() {
    await connectRedis();

    // Start scheduler in the background and hold onto its promise
    schedulerPromise = startScheduler(() => isShuttingDown);

    console.log("Harbor worker started");

    while (!isShuttingDown) {
        try {
            while (!isShuttingDown && runningJobs.size < concurrency) {
                startTrackedJob();
            }

            if (runningJobs.size > 0) {
                const processed = await Promise.race(runningJobs);

                if (!processed && !isShuttingDown) {
                    await new Promise((resolve) => setTimeout(resolve, 1000));
                }
            }
        } catch (error) {
            console.error("Worker loop error:", error);
            if (!isShuttingDown) {
                await new Promise((resolve) => setTimeout(resolve, 1000));
            }
        }
    }
}

async function shutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;

    console.log(`\nReceived ${signal}. Waiting for ${runningJobs.size} running job(s) and scheduler to finish...`);

    // Wait for both active webhook deliveries AND any in-progress scheduler/recovery evals
    await Promise.allSettled([
        ...runningJobs,
        schedulerPromise,
    ]);

    await redis.quit();
    console.log("Worker shut down cleanly.");
    process.exit(0);
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

startWorker();