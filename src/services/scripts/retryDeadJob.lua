
local jobId = ARGV[1]
local projectId = ARGV[2]

-- Check whether the job is in the dead queue
local isDead = redis.call("LPOS", KEYS[1], jobId)

if not isDead then
    return 0
end

-- Check job ownership
local jobProjectId = redis.call(
    "HGET",
    KEYS[2],
    "projectId"
)

if jobProjectId ~= projectId then
    return 0
end

-- Check job status
local status = redis.call(
    "HGET",
    KEYS[2],
    "status"
)

if status ~= "failed" then
    return 0
end

-- Remove stale duplicates and any old ownership/queue state before requeueing.
redis.call("LREM", KEYS[1], 0, jobId)
redis.call("LREM", KEYS[3], 0, jobId)
redis.call("ZREM", KEYS[4], jobId)
redis.call("LREM", KEYS[5], 0, jobId)
redis.call("ZREM", KEYS[6], jobId)

-- Reset job information
redis.call(
    "HSET",
    KEYS[2],
    "status", "waiting",
    "attempts", 0
)

redis.call(
    "HDEL",
    KEYS[2],
    "failedReason",
    "deadAt",
    "ownershipToken"
)

-- Add back to waiting queue
redis.call("RPUSH", KEYS[3], jobId)

return 1
