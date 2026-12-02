require("dotenv").config();

const app = require("./app");
const { connectRedis } = require("./config/redis");
const { startScheduler } = require("./services/scheduler");

const PORT = process.env.PORT || 3000;

async function startServer() {
    await connectRedis();

    startScheduler();

    app.listen(PORT, () => {
        console.log(`Harbor running on port ${PORT}`);
    });
}

startServer();