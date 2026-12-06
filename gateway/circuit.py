import asyncio
import uuid

from redis.asyncio import Redis


CIRCUIT_STATE_KEY = "gateway:backend:circuit"
FAILURE_THRESHOLD = 5
COOLDOWN_SECONDS = 10
MAX_BACKEND_RETRIES = 2

_ELIGIBLE_BACKENDS_SCRIPT = """
local seconds, microseconds = unpack(redis.call("TIME"))
local now_ms = seconds * 1000 + math.floor(microseconds / 1000)
local available = {}

for _, backend in ipairs(ARGV) do
    local state = redis.call("HGET", KEYS[1], "state:" .. backend) or "closed"
    if state == "closed" then
        table.insert(available, backend)
    elseif state == "open" then
        local open_until = tonumber(
            redis.call("HGET", KEYS[1], "open_until_ms:" .. backend)
        ) or 0
        if open_until <= now_ms then
            table.insert(available, backend)
        end
    end
end

return available
"""

_ACQUIRE_CIRCUIT_SCRIPT = """
local backend = ARGV[1]
local probe_token = ARGV[2]
local state_field = "state:" .. backend
local state = redis.call("HGET", KEYS[1], state_field) or "closed"

if state == "closed" then
    return {1, "closed", ""}
end

if state ~= "open" then
    return {0, state, ""}
end

local seconds, microseconds = unpack(redis.call("TIME"))
local now_ms = seconds * 1000 + math.floor(microseconds / 1000)
local open_until = tonumber(
    redis.call("HGET", KEYS[1], "open_until_ms:" .. backend)
) or 0

if open_until > now_ms then
    return {0, "open", ""}
end

redis.call("HSET", KEYS[1], state_field, "half_open")
redis.call("HSET", KEYS[1], "probe_token:" .. backend, probe_token)
return {1, "half_open", probe_token}
"""

_RECORD_SUCCESS_SCRIPT = """
local backend = ARGV[1]
local probe_token = ARGV[2]
local state_field = "state:" .. backend
local state = redis.call("HGET", KEYS[1], state_field) or "closed"

if state == "closed" and probe_token == "" then
    redis.call("HDEL", KEYS[1], "failures:" .. backend)
elseif state == "half_open"
    and probe_token ~= ""
    and redis.call("HGET", KEYS[1], "probe_token:" .. backend) == probe_token then
    redis.call("HSET", KEYS[1], state_field, "closed")
    redis.call("HDEL", KEYS[1], "failures:" .. backend)
    redis.call("HDEL", KEYS[1], "open_until_ms:" .. backend)
    redis.call("HDEL", KEYS[1], "probe_token:" .. backend)
end

return 1
"""

_RECORD_FAILURE_SCRIPT = """
local backend = ARGV[1]
local probe_token = ARGV[2]
local failure_threshold = tonumber(ARGV[3])
local cooldown_ms = tonumber(ARGV[4])
local state_field = "state:" .. backend
local state = redis.call("HGET", KEYS[1], state_field) or "closed"

local function open_circuit(failure_count)
    local seconds, microseconds = unpack(redis.call("TIME"))
    local now_ms = seconds * 1000 + math.floor(microseconds / 1000)
    redis.call("HSET", KEYS[1], state_field, "open")
    redis.call("HSET", KEYS[1], "failures:" .. backend, failure_count)
    redis.call("HSET", KEYS[1], "open_until_ms:" .. backend, now_ms + cooldown_ms)
    redis.call("HDEL", KEYS[1], "probe_token:" .. backend)
end

if state == "half_open" then
    if probe_token ~= ""
        and redis.call("HGET", KEYS[1], "probe_token:" .. backend) == probe_token then
        open_circuit(failure_threshold)
        return failure_threshold
    end
    return 0
end

if state ~= "closed" or probe_token ~= "" then
    return 0
end

local failures = redis.call("HINCRBY", KEYS[1], "failures:" .. backend, 1)
if failures >= failure_threshold then
    open_circuit(failures)
end
return failures
"""

_ABANDON_PROBE_SCRIPT = """
local backend = ARGV[1]
local probe_token = ARGV[2]
if probe_token == "" then
    return 0
end

local state_field = "state:" .. backend
if redis.call("HGET", KEYS[1], state_field) ~= "half_open"
    or redis.call("HGET", KEYS[1], "probe_token:" .. backend) ~= probe_token then
    return 0
end

local cooldown_ms = tonumber(ARGV[3])
local seconds, microseconds = unpack(redis.call("TIME"))
local now_ms = seconds * 1000 + math.floor(microseconds / 1000)
redis.call("HSET", KEYS[1], state_field, "open")
redis.call("HSET", KEYS[1], "open_until_ms:" .. backend, now_ms + cooldown_ms)
redis.call("HDEL", KEYS[1], "probe_token:" .. backend)
return 1
"""


class CircuitLease:
    def __init__(
        self,
        breaker: "CircuitBreaker",
        backend: str,
        probe_token: str,
    ) -> None:
        self._breaker = breaker
        self._backend = backend
        self._probe_token = probe_token
        self._lock = asyncio.Lock()
        self._finished = False

    async def succeed(self) -> None:
        await self._finish("success")

    async def fail(self) -> None:
        await self._finish("failure")

    async def abandon(self) -> None:
        await self._finish("abandon")

    async def _finish(self, outcome: str) -> None:
        async with self._lock:
            if self._finished:
                return

            if outcome == "success":
                await self._breaker._record_success(self._backend, self._probe_token)
            elif outcome == "failure":
                await self._breaker._record_failure(self._backend, self._probe_token)
            else:
                await self._breaker._abandon_probe(self._backend, self._probe_token)
            self._finished = True


class CircuitBreaker:
    def __init__(
        self,
        redis_client: Redis,
        failure_threshold: int = FAILURE_THRESHOLD,
        cooldown_seconds: int = COOLDOWN_SECONDS,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be at least 1")
        if cooldown_seconds < 1:
            raise ValueError("cooldown_seconds must be at least 1")

        self._redis = redis_client
        self._failure_threshold = failure_threshold
        self._cooldown_ms = cooldown_seconds * 1000

    async def eligible_backends(self, backends: tuple[str, ...]) -> tuple[str, ...]:
        if not backends:
            return ()

        eligible = await self._redis.eval(
            _ELIGIBLE_BACKENDS_SCRIPT,
            1,
            CIRCUIT_STATE_KEY,
            *backends,
        )
        return tuple(eligible)

    async def try_acquire(self, backend: str) -> CircuitLease | None:
        probe_token = uuid.uuid4().hex
        result = await self._redis.eval(
            _ACQUIRE_CIRCUIT_SCRIPT,
            1,
            CIRCUIT_STATE_KEY,
            backend,
            probe_token,
        )
        if int(result[0]) != 1:
            return None

        lease_token = result[2] if result[1] == "half_open" else ""
        return CircuitLease(self, backend, lease_token)

    async def _record_success(self, backend: str, probe_token: str) -> None:
        await self._redis.eval(
            _RECORD_SUCCESS_SCRIPT,
            1,
            CIRCUIT_STATE_KEY,
            backend,
            probe_token,
        )

    async def _record_failure(self, backend: str, probe_token: str) -> None:
        await self._redis.eval(
            _RECORD_FAILURE_SCRIPT,
            1,
            CIRCUIT_STATE_KEY,
            backend,
            probe_token,
            self._failure_threshold,
            self._cooldown_ms,
        )

    async def _abandon_probe(self, backend: str, probe_token: str) -> None:
        await self._redis.eval(
            _ABANDON_PROBE_SCRIPT,
            1,
            CIRCUIT_STATE_KEY,
            backend,
            probe_token,
            self._cooldown_ms,
        )
