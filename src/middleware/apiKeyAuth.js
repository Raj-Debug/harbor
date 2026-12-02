const { hashApiKey } = require("../services/project");
const { redis } = require("../config/redis");

async function apiKeyAuth(req, res, next) {
    try {
        const authHeader = req.headers.authorization;

        if (!authHeader || !authHeader.startsWith("Bearer ")) {
            return res.status(401).json({
                error: "API key required"
            });
        }

        const apiKey = authHeader.split(" ")[1];
        const hashedKey = hashApiKey(apiKey);

        const projectId = await redis.get(
            `harbor:apikey:${hashedKey}`
        );

        if (!projectId) {
            return res.status(401).json({
                error: "Invalid API key"
            });
        }

        req.projectId = projectId;

        next();

    } catch (error) {
        console.error("API authentication error:", error);

        res.status(500).json({
            error: "Authentication failed"
        });
    }
}

module.exports = apiKeyAuth;