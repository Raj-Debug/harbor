const { randomUUID, randomBytes, createHash } = require("crypto");
const { redis } = require("../config/redis");

function generateApiKey() {
    return randomBytes(32).toString("hex");
}

function hashApiKey(apiKey) {
    return createHash("sha256")
        .update(apiKey)
        .digest("hex");
}

async function createProject(name) {
    const projectId = randomUUID();
    const apiKey = generateApiKey();
    const hashedKey = hashApiKey(apiKey);

    await redis.hSet(`harbor:project:${projectId}`, {
        projectId,
        name,
        createdAt: Date.now().toString()
    });

    await redis.set(`harbor:apikey:${hashedKey}`, projectId);

    return {
        projectId,
        name,
        apiKey
    };
}

module.exports = {
    generateApiKey,
    hashApiKey,
    createProject
};