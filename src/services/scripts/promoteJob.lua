local jobId = ARGV[1]
local now = tonumber(ARGV[2])

local retryAt = redis.call("ZSCORE", KEYS[1], jobId)

if not retryAt or tonumber(retryAt) > now then
    return 0
end

local status = redis.call("HGET", KEYS[3], "status")
redis.call("ZREM", KEYS[1], jobId)

if status ~= "delayed" then
    return 0
end

redis.call("LREM", KEYS[2], 0, jobId)
redis.call("RPUSH", KEYS[2], jobId)
redis.call("HSET", KEYS[3], "status", "waiting")

return 1
