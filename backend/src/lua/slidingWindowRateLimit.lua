-- Atomic Sliding-Window Rate Limiter in Redis Lua
-- KEYS[1] = rate limit key (e.g. "ratelimit:tenant:default")
-- ARGV[1] = current timestamp in milliseconds
-- ARGV[2] = window size in milliseconds
-- ARGV[3] = max allowed requests in window
-- ARGV[4] = unique member id for this request

local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

local clear_before = now - window

-- Remove expired timestamps outside the sliding window
redis.call('ZREMRANGEBYSCORE', key, '-inf', clear_before)

local current_count = redis.call('ZCARD', key)

if current_count < limit then
  redis.call('ZADD', key, now, member)
  redis.call('PEXPIRE', key, window)
  return {1, limit - current_count - 1, 0}
else
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local retry_after_ms = 0
  if #oldest >= 2 then
    retry_after_ms = math.max(0, window - (now - tonumber(oldest[2])))
  end
  return {0, 0, retry_after_ms}
end
