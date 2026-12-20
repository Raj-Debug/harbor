-- Discard stale or duplicate queue entries until a live waiting job is found.
local jobId = nil
local jobKey = nil

while true do
    jobId = redis.call("LPOP", KEYS[1])

    if not jobId then
        return nil
    end

    jobKey = "harbor:job:" .. jobId
    local status = redis.call("HGET", jobKey, "status")

    if status == "waiting" then
        break
    end
end

-- 2. Prepare ownership information
local ownershipToken = ARGV[1]
local now = tonumber(ARGV[2])
local timeoutMs = tonumber(redis.call("HGET", jobKey, "timeoutMs")) or 5000
local leaseExpiry = now + timeoutMs + 10000

-- 4. Move job into processing
redis.call("LREM", KEYS[2], 0, jobId)
redis.call("RPUSH", KEYS[2], jobId)

-- 5. Assign ownership and status
redis.call(
    "HSET",
    jobKey,
    "status", "processing",
    "ownershipToken", ownershipToken
)

-- 6. Create its fixed lease
redis.call("ZADD", KEYS[3], leaseExpiry, jobId)

return jobId
