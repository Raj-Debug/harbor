require("dotenv").config();

const { connectRedis } = require("../config/redis");
const { processJob } = require("./worker");
const { startScheduler } = require("../services/scheduler");
const { recoverJobs } = require("../services/recovery");

const concurrency = 3;
const runningJobs = new Set();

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

    startScheduler();

    console.log("Harbor worker started");

    while (true) {
        try {
          while (runningJobs.size < concurrency) {
    startTrackedJob();
}

const processed = await Promise.race(runningJobs);

if (!processed) {
    await new Promise(resolve => setTimeout(resolve, 1000));
} 
        } catch (error) {
            console.error("Worker loop error:", error);
            await new Promise(resolve => setTimeout(resolve, 1000));
        }
    }
}

startWorker();