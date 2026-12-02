local existingJobId = redis.call("GET", KEYS[1])

if existingJobId then
    local existingRequestHash = redis.call(
        "HGET",
        "harbor:job:" .. existingJobId,
        "requestHash"
    )

    if existingRequestHash ~= ARGV[6] then
        return "CONFLICT"
    end

    return existingJobId
end

local jobId = ARGV[1]

redis.call("HSET", KEYS[2],
    "jobId", jobId,
    "name", ARGV[2],
    "attempts", "0",
    "maxAttempts", "3",
    "createdAt", ARGV[4],
    "data", ARGV[3],
    "status", "waiting",
    "idempotencyKey", ARGV[5],
    "requestHash", ARGV[6],
    "projectId", ARGV[7]
)

redis.call("SET", KEYS[1], jobId)
redis.call("RPUSH", KEYS[3], jobId)

return jobId