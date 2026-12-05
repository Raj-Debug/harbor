const { redis } = require("../config/redis");

function loadRecoveryScript() {
    const fs = require("fs");
    const path = require("path");

    return fs.readFileSync(
        path.join(__dirname, "scripts", "recoverJob.lua"),
        "utf8"
    );
}

const recoveryScript = loadRecoveryScript();
async function recoverJobs() {
    const expiredJobs = await redis.zRangeByScore(
        "harbor:queue:leases",
        0,
        Date.now()
    );

    for (const jobId of expiredJobs) {
        await redis.eval(recoveryScript, {
            keys: [
                "harbor:queue:leases",
                "harbor:queue:processing",
                "harbor:queue:waiting",
                `harbor:job:${jobId}`,
                "harbor:queue:dead"
            ],
            arguments: [jobId, Date.now().toString()]
        });
    }
}

module.exports = { recoverJobs };