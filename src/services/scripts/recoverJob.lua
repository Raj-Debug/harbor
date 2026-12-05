local jobId = ARGV[1]
local now = tonumber(ARGV[2])

local leaseExpiry = redis.call("ZSCORE", KEYS[1], jobId)
local status = redis.call("HGET", KEYS[4], "status")

if not leaseExpiry or tonumber(leaseExpiry) > now then
    return 0
end

if status ~= "processing" then
    redis.call("ZREM", KEYS[1], jobId)
    redis.call("LREM", KEYS[2], 0, jobId)
    return 0
end

redis.call("ZREM", KEYS[1], jobId)
redis.call("LREM", KEYS[2], 0, jobId)
redis.call("HDEL", KEYS[4], "ownershipToken")

local attempts = (tonumber(redis.call("HGET", KEYS[4], "attempts")) or 0) + 1
local maxAttempts = tonumber(redis.call("HGET", KEYS[4], "maxAttempts")) or 3

if attempts >= maxAttempts then
    redis.call("LREM", KEYS[5], 0, jobId)
    redis.call("RPUSH", KEYS[5], jobId)
    redis.call(
        "HSET",
        KEYS[4],
        "status", "dead",
        "attempts", attempts,
        "failedReason", "Lease expired"
    )
    return 2
end

redis.call("LREM", KEYS[3], 0, jobId)
redis.call("RPUSH", KEYS[3], jobId)
redis.call(
    "HSET",
    KEYS[4],
    "status", "waiting",
    "attempts", attempts
)

return 1
