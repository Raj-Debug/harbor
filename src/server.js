require("dotenv").config();

const app = require("./app");
const { connectRedis } = require("./config/redis");

const PORT = process.env.PORT || 3000;

async function startServer() {
    await connectRedis();

    app.listen(PORT, () => {
        console.log(`Harbor running on port ${PORT}`);
    });
}

startServer();