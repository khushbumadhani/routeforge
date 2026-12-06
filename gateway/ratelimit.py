from redis.asyncio import Redis


TOKEN_BUCKET_SCRIPT = """
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = redis.call("TIME")
local now_seconds = tonumber(now[1]) + tonumber(now[2]) / 1000000
local bucket = redis.call("HMGET", KEYS[1], "tokens", "last_refill_ts")
local tokens = tonumber(bucket[1])
local last_refill_ts = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
end
if last_refill_ts == nil then
    last_refill_ts = now_seconds
end

local elapsed = math.max(0, now_seconds - last_refill_ts)
tokens = math.min(capacity, tokens + elapsed * refill_rate)

local allowed = 0
local retry_after = 0
if tokens >= 1 then
    tokens = tokens - 1
    allowed = 1
else
    retry_after = math.ceil((1 - tokens) / refill_rate)
end

redis.call("HSET", KEYS[1], "tokens", tokens, "last_refill_ts", now_seconds)
redis.call("EXPIRE", KEYS[1], math.ceil(capacity / refill_rate) + 1)
return {allowed, retry_after}
"""


async def consume_request_token(
    redis_client: Redis,
    tenant_id: str,
    rpm_limit: int,
) -> int | None:
    """Atomically consume a tenant request token using Redis server time."""
    key = f"rl:{{{tenant_id}}}:rpm"
    refill_rate = rpm_limit / 60
    result = await redis_client.eval(
        TOKEN_BUCKET_SCRIPT,
        1,
        key,
        str(rpm_limit),
        str(refill_rate),
    )
    allowed, retry_after = result
    if allowed:
        return None
    return int(retry_after)
