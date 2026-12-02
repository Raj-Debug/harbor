require("dotenv").config();

const { connectRedis } = require("./config/redis");
const { addJob } = require("./services/queue");

async function test() {
    await connectRedis();

    const jobId = await addJob("send-email", {
        to: "test@example.com",
        subject: "Harbor test"
    });

    console.log("Created job:", jobId);

    process.exit(0);
}

test();