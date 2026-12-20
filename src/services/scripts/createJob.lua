local idempotencyKey = ARGV[8]

if idempotencyKey ~= "" then
    local existingJobId = redis.call("GET", KEYS[1])

    if existingJobId then
        local existingRequestHash = redis.call(
            "HGET",
            "harbor:job:" .. existingJobId,
            "requestHash"
        )

        if existingRequestHash ~= ARGV[9] then
            return "CONFLICT"
        end

        return { existingJobId, "0" }
    end
end

local jobId = ARGV[1]

redis.call("HSET", KEYS[2],
    "jobId", jobId,
    "url", ARGV[2],
    "method", ARGV[3],
    "headers", ARGV[4],
    "payload", ARGV[5],
    "timeoutMs", ARGV[6],
    "attempts", "0",
    "maxAttempts", "3",
    "createdAt", ARGV[7],
    "status", "waiting"
)

if idempotencyKey ~= "" then
    redis.call("HSET", KEYS[2],
        "idempotencyKey", idempotencyKey,
        "requestHash", ARGV[9]
    )
    redis.call("SET", KEYS[1], jobId)
end

redis.call("RPUSH", KEYS[3], jobId)

return { jobId, "1" }