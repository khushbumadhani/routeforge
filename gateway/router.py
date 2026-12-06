import asyncio
from collections.abc import Sequence

from redis.asyncio import Redis


IN_FLIGHT_KEY = "gateway:backend:inflight"
ROUTING_CURSOR_KEY = "gateway:backend:routing_cursor"

_ACQUIRE_LEAST_IN_FLIGHT_SCRIPT = """
local count = #ARGV
if count == 0 then
    return nil
end

local cursor = tonumber(redis.call("GET", KEYS[2])) or 0
local selected_backend = nil
local selected_index = nil
local lowest_count = nil

for offset = 1, count do
    local index = ((cursor + offset - 1) % count) + 1
    local backend = ARGV[index]
    local in_flight = tonumber(redis.call("HGET", KEYS[1], backend)) or 0
    if lowest_count == nil or in_flight < lowest_count then
        selected_backend = backend
        selected_index = index
        lowest_count = in_flight
    end
end

redis.call("HINCRBY", KEYS[1], selected_backend, 1)
redis.call("SET", KEYS[2], selected_index)
return selected_backend
"""

_RELEASE_IN_FLIGHT_SCRIPT = """
local in_flight = tonumber(redis.call("HGET", KEYS[1], ARGV[1])) or 0
if in_flight <= 0 then
    return 0
end
return redis.call("HINCRBY", KEYS[1], ARGV[1], -1)
"""


async def acquire_least_in_flight(
    redis_client: Redis,
    backends: Sequence[str],
) -> str | None:
    """Atomically reserve the least-busy backend, rotating ties fairly."""
    if not backends:
        return None

    selected = await redis_client.eval(
        _ACQUIRE_LEAST_IN_FLIGHT_SCRIPT,
        2,
        IN_FLIGHT_KEY,
        ROUTING_CURSOR_KEY,
        *backends,
    )
    if isinstance(selected, bytes):
        selected = selected.decode("utf-8")
    return selected if isinstance(selected, str) else None


async def increment_in_flight(redis_client: Redis, backend: str) -> None:
    await redis_client.hincrby(IN_FLIGHT_KEY, backend, 1)


async def decrement_in_flight(redis_client: Redis, backend: str) -> None:
    await redis_client.eval(
        _RELEASE_IN_FLIGHT_SCRIPT,
        1,
        IN_FLIGHT_KEY,
        backend,
    )


class BackendLease:
    def __init__(self, redis_client: Redis, backend: str) -> None:
        self._redis_client = redis_client
        self._backend = backend
        self._lock = asyncio.Lock()
        self._released = False

    async def release(self) -> None:
        async with self._lock:
            if self._released:
                return
            await decrement_in_flight(self._redis_client, self._backend)
            self._released = True
