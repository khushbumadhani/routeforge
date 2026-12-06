import asyncio
import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Annotated, Any, Literal

import asyncpg
import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator
from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.background import BackgroundTask

from auth import Tenant, require_tenant
from config import DATABASE_URL, REDIS_URL, ROUTING_STRATEGY, load_backends
from circuit import CircuitBreaker, CircuitLease, MAX_BACKEND_RETRIES
from db import hash_api_key, initialize_database
from ratelimit import consume_request_token
from router import (
    BackendLease,
    acquire_least_in_flight,
    increment_in_flight,
)


BACKENDS = load_backends()
BACKEND_HEALTH_INTERVAL_SECONDS = 5.0
BACKEND_HEALTH_TIMEOUT_SECONDS = 2.0


class BackendPool:
    def __init__(self, backends: tuple[str, ...]) -> None:
        self.backends = backends
        self._healthy = {backend: False for backend in backends}
        self._next_index = 0
        self._lock = asyncio.Lock()

    async def refresh_health(self, client: httpx.AsyncClient) -> None:
        await asyncio.gather(
            *(self._check_backend(client, backend) for backend in self.backends)
        )

    async def _check_backend(
        self,
        client: httpx.AsyncClient,
        backend: str,
    ) -> None:
        try:
            response = await client.get(
                f"{backend}/health",
                timeout=BACKEND_HEALTH_TIMEOUT_SECONDS,
            )
            healthy = response.is_success
        except httpx.HTTPError:
            healthy = False

        async with self._lock:
            self._healthy[backend] = healthy

    async def next_healthy(self, excluded: set[str]) -> str | None:
        async with self._lock:
            for _ in self.backends:
                backend = self.backends[self._next_index]
                self._next_index = (self._next_index + 1) % len(self.backends)
                if self._healthy[backend] and backend not in excluded:
                    return backend
        return None

    async def healthy_backends(self, excluded: set[str]) -> tuple[str, ...]:
        async with self._lock:
            return tuple(
                backend
                for backend in self.backends
                if self._healthy[backend] and backend not in excluded
            )

    async def mark_unhealthy(self, backend: str) -> None:
        async with self._lock:
            self._healthy[backend] = False

    async def health_snapshot(self) -> dict[str, bool]:
        async with self._lock:
            return self._healthy.copy()


async def monitor_backend_health(
    backend_pool: BackendPool,
    client: httpx.AsyncClient,
) -> None:
    while True:
        await asyncio.sleep(BACKEND_HEALTH_INTERVAL_SECONDS)
        await backend_pool.refresh_health(client)


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatCompletionRequest(BaseModel):
    model: str = "chat-small"
    stream: bool = False
    messages: list[ChatMessage]
    model_config = {"extra": "allow"}


class TenantRegistrationRequest(BaseModel):
    name: str = Field(min_length=2, max_length=100)

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        normalized = value.strip()
        if len(normalized) < 2:
            raise ValueError("Organization name must contain at least 2 characters")
        return normalized


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    timeout = httpx.Timeout(60.0, connect=3.0)
    http_client = httpx.AsyncClient(timeout=timeout)
    redis_client = Redis.from_url(REDIS_URL, decode_responses=True)
    db_pool: asyncpg.Pool | None = None
    health_monitor: asyncio.Task[None] | None = None
    try:
        db_pool = await asyncpg.create_pool(DATABASE_URL)
        await redis_client.ping()
        await initialize_database(db_pool)
        backend_pool = BackendPool(BACKENDS)
        await backend_pool.refresh_health(http_client)
        app.state.http_client = http_client
        app.state.redis_client = redis_client
        app.state.db_pool = db_pool
        app.state.backend_pool = backend_pool
        app.state.circuit_breaker = CircuitBreaker(redis_client)
        health_monitor = asyncio.create_task(
            monitor_backend_health(backend_pool, http_client)
        )
        yield
    finally:
        if health_monitor is not None:
            health_monitor.cancel()
            with suppress(asyncio.CancelledError):
                await health_monitor
        if db_pool is not None:
            await db_pool.close()
        await redis_client.aclose()
        await http_client.aclose()


app = FastAPI(
    title="RouteForge Gateway",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)


def error_response(
    message: str,
    error_type: str,
    code: str,
    status_code: int,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        headers=headers,
        content={
            "error": {
                "message": message,
                "type": error_type,
                "code": code,
            }
        },
    )


def upstream_headers(upstream: httpx.Response, backend: str) -> dict[str, str]:
    headers = {"X-RouteForge-Backend": backend}
    content_type = upstream.headers.get("content-type")
    if content_type:
        headers["content-type"] = content_type
    return headers


async def finish_backend_attempt(
    upstream: httpx.Response | None,
    backend_lease: BackendLease,
    circuit_lease: CircuitLease,
    outcome: Literal["success", "failure", "abandon"],
) -> None:
    try:
        if upstream is not None:
            await upstream.aclose()
    finally:
        try:
            if outcome == "success":
                await circuit_lease.succeed()
            elif outcome == "failure":
                await circuit_lease.fail()
            else:
                await circuit_lease.abandon()
        finally:
            await backend_lease.release()


@app.exception_handler(HTTPException)
async def handle_http_exception(
    _request: Request,
    exc: HTTPException,
) -> JSONResponse:
    if exc.status_code == 401:
        return error_response(
            "Missing or invalid API key",
            "authentication_error",
            "invalid_api_key",
            401,
            headers=exc.headers,
        )
    return error_response(
        str(exc.detail),
        "request_error",
        "http_error",
        exc.status_code,
        headers=exc.headers,
    )


@app.exception_handler(RequestValidationError)
async def handle_invalid_request(
    _request: Request,
    _exc: RequestValidationError,
) -> JSONResponse:
    return error_response(
        "Invalid request",
        "invalid_request_error",
        "invalid_request",
        422,
    )


@app.get("/health")
async def health(request: Request) -> dict[str, Any]:
    backend_pool: BackendPool = request.app.state.backend_pool
    backends = await backend_pool.health_snapshot()
    return {
        "status": "ok" if all(backends.values()) else "degraded",
        "backends": backends,
    }


@app.post(
    "/admin/backends/{backend_name}/down/{down}",
    response_model=None,
)
async def set_backend_down(
    backend_name: str,
    down: bool,
    request: Request,
) -> Response | dict[str, Any]:
    backend_pool: BackendPool = request.app.state.backend_pool
    client: httpx.AsyncClient = request.app.state.http_client

    backend = next(
        (
            configured
            for configured in BACKENDS
            if configured.rstrip("/").split("//")[-1].split(":")[0] == backend_name
        ),
        None,
    )
    if backend is None:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown backend: {backend_name}",
        )

    try:
        upstream = await client.post(
            f"{backend}/admin/down/{str(down).lower()}",
            timeout=BACKEND_HEALTH_TIMEOUT_SECONDS,
        )
    except httpx.HTTPError:
        await backend_pool.mark_unhealthy(backend)
        return error_response(
            "Could not reach the backend",
            "upstream_error",
            "upstream_connection_error",
            502,
        )

    if upstream.is_error:
        await backend_pool.mark_unhealthy(backend)
        return error_response(
            "The backend could not change its down state",
            "upstream_error",
            "upstream_server_error",
            upstream.status_code,
        )

    if down:
        await backend_pool.mark_unhealthy(backend)
    else:
        await backend_pool.refresh_health(client)

    result = upstream.json()
    return {
        "backend": result.get("backend", backend_name),
        "down": result.get("down", down),
        "gateway_health": (await backend_pool.health_snapshot())[backend],
    }


@app.post("/v1/tenants/register", status_code=201)
async def register_tenant(
    registration: TenantRegistrationRequest,
    request: Request,
    response: Response,
) -> dict[str, str | int]:
    tenant_id = f"tenant_{uuid.uuid4().hex}"
    api_key = f"rf_{secrets.token_urlsafe(32)}"
    rpm_limit = 60
    db_pool: asyncpg.Pool = request.app.state.db_pool

    async with db_pool.acquire() as connection:
        async with connection.transaction():
            await connection.execute(
                """
                INSERT INTO tenants (id, name, rpm_limit)
                VALUES ($1, $2, $3)
                """,
                tenant_id,
                registration.name,
                rpm_limit,
            )
            await connection.execute(
                """
                INSERT INTO api_keys (tenant_id, key_hash, status)
                VALUES ($1, $2, 'active')
                """,
                tenant_id,
                hash_api_key(api_key),
            )

    response.headers["Cache-Control"] = "no-store"
    return {
        "tenant_id": tenant_id,
        "name": registration.name,
        "api_key": api_key,
        "rpm_limit": rpm_limit,
    }


@app.post("/v1/chat/completions")
async def chat_completions(
    request_body: ChatCompletionRequest,
    request: Request,
    _tenant: Annotated[Tenant, Depends(require_tenant)],
) -> Response:
    redis_client: Redis = request.app.state.redis_client
    try:
        retry_after = await consume_request_token(
            redis_client,
            _tenant.id,
            _tenant.rpm_limit,
        )
    except RedisError:
        return error_response(
            "The rate limiter is unavailable",
            "service_unavailable_error",
            "rate_limit_unavailable",
            503,
        )
    if retry_after is not None:
        return error_response(
            f"Rate limit exceeded. Retry in {retry_after} seconds.",
            "rate_limit_error",
            "rate_limit_exceeded",
            429,
            headers={"Retry-After": str(retry_after)},
        )

    client: httpx.AsyncClient = request.app.state.http_client
    backend_pool: BackendPool = request.app.state.backend_pool
    circuit_breaker: CircuitBreaker = request.app.state.circuit_breaker
    attempted: set[str] = set()
    skipped: set[str] = set()
    last_error: tuple[str, str, str, int] | None = None
    stream_attempt: tuple[
        httpx.Response,
        str,
        BackendLease,
        CircuitLease,
        AsyncIterator[bytes],
        bytes,
    ] | None = None
    max_attempts = min(len(BACKENDS), MAX_BACKEND_RETRIES + 1)
    attempt_count = 0

    health_snapshot = await backend_pool.health_snapshot()
    if not any(health_snapshot.values()):
        await backend_pool.refresh_health(client)

    while attempt_count < max_attempts:
        try:
            healthy = await backend_pool.healthy_backends(attempted | skipped)
            candidates = await circuit_breaker.eligible_backends(healthy)
            if ROUTING_STRATEGY == "least_inflight":
                backend = await acquire_least_in_flight(redis_client, candidates)
            else:
                excluded = set(BACKENDS).difference(candidates)
                backend = await backend_pool.next_healthy(excluded)
                if backend is not None:
                    await increment_in_flight(redis_client, backend)
        except RedisError:
            return error_response(
                "Backend routing or circuit-breaker state is unavailable",
                "service_unavailable_error",
                "routing_state_unavailable",
                503,
            )

        if backend is None:
            break
        backend_lease = BackendLease(redis_client, backend)
        try:
            circuit_lease = await circuit_breaker.try_acquire(backend)
        except asyncio.CancelledError:
            await backend_lease.release()
            raise
        except RedisError:
            await backend_lease.release()
            return error_response(
                "Circuit-breaker state is unavailable",
                "service_unavailable_error",
                "circuit_breaker_unavailable",
                503,
            )

        if circuit_lease is None:
            skipped.add(backend)
            await backend_lease.release()
            continue

        attempted.add(backend)
        attempt_count += 1

        try:
            upstream_request = client.build_request(
                "POST",
                f"{backend}/v1/chat/completions",
                json=request_body.model_dump(),
                headers={"accept": request.headers.get("accept", "*/*")},
            )
            upstream = await client.send(upstream_request, stream=True)
        except asyncio.CancelledError:
            await finish_backend_attempt(
                None,
                backend_lease,
                circuit_lease,
                "abandon",
            )
            raise
        except httpx.TimeoutException:
            await backend_pool.mark_unhealthy(backend)
            try:
                await finish_backend_attempt(
                    None,
                    backend_lease,
                    circuit_lease,
                    "failure",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            last_error = (
                "The backend request timed out",
                "upstream_error",
                "upstream_timeout",
                504,
            )
            continue
        except httpx.HTTPError:
            await backend_pool.mark_unhealthy(backend)
            try:
                await finish_backend_attempt(
                    None,
                    backend_lease,
                    circuit_lease,
                    "failure",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            last_error = (
                "Could not connect to the backend",
                "upstream_error",
                "upstream_connection_error",
                502,
            )
            continue

        if upstream.status_code >= 500:
            status_code = upstream.status_code
            await backend_pool.mark_unhealthy(backend)
            try:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "failure",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            last_error = (
                "The backend returned a server error",
                "upstream_error",
                "upstream_server_error",
                status_code,
            )
            continue

        if not request_body.stream:
            try:
                content = await upstream.aread()
            except asyncio.CancelledError:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "abandon",
                )
                raise
            except httpx.TimeoutException:
                await backend_pool.mark_unhealthy(backend)
                try:
                    await finish_backend_attempt(
                        upstream,
                        backend_lease,
                        circuit_lease,
                        "failure",
                    )
                except RedisError:
                    return error_response(
                        "Circuit-breaker state is unavailable",
                        "service_unavailable_error",
                        "circuit_breaker_unavailable",
                        503,
                    )
                last_error = (
                    "The backend response timed out",
                    "upstream_error",
                    "upstream_timeout",
                    504,
                )
                continue
            except httpx.HTTPError:
                await backend_pool.mark_unhealthy(backend)
                try:
                    await finish_backend_attempt(
                        upstream,
                        backend_lease,
                        circuit_lease,
                        "failure",
                    )
                except RedisError:
                    return error_response(
                        "Circuit-breaker state is unavailable",
                        "service_unavailable_error",
                        "circuit_breaker_unavailable",
                        503,
                    )
                last_error = (
                    "Could not read the backend response",
                    "upstream_error",
                    "upstream_read_error",
                    502,
                )
                continue

            status_code = upstream.status_code
            headers = upstream_headers(upstream, backend)
            try:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "success",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            return Response(
                content=content,
                status_code=status_code,
                headers=headers,
            )

        stream_iterator = upstream.aiter_raw()
        try:
            first_chunk = await stream_iterator.__anext__()
        except StopAsyncIteration:
            status_code = upstream.status_code
            headers = upstream_headers(upstream, backend)
            try:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "success",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            return Response(content=b"", status_code=status_code, headers=headers)
        except asyncio.CancelledError:
            await finish_backend_attempt(
                upstream,
                backend_lease,
                circuit_lease,
                "abandon",
            )
            raise
        except httpx.TimeoutException:
            await backend_pool.mark_unhealthy(backend)
            try:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "failure",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            last_error = (
                "The backend timed out before streaming began",
                "upstream_error",
                "upstream_timeout",
                504,
            )
            continue
        except httpx.HTTPError:
            await backend_pool.mark_unhealthy(backend)
            try:
                await finish_backend_attempt(
                    upstream,
                    backend_lease,
                    circuit_lease,
                    "failure",
                )
            except RedisError:
                return error_response(
                    "Circuit-breaker state is unavailable",
                    "service_unavailable_error",
                    "circuit_breaker_unavailable",
                    503,
                )
            last_error = (
                "The backend stream failed before it started",
                "upstream_error",
                "upstream_stream_error",
                502,
            )
            continue

        stream_attempt = (
            upstream,
            backend,
            backend_lease,
            circuit_lease,
            stream_iterator,
            first_chunk,
        )
        break

    if stream_attempt is None:
        if last_error is not None:
            return error_response(*last_error)
        return error_response(
            "No backends are currently available",
            "upstream_error",
            "no_healthy_backends",
            503,
        )

    (
        upstream,
        backend,
        backend_lease,
        circuit_lease,
        stream_iterator,
        first_chunk,
    ) = stream_attempt
    cleanup_lock = asyncio.Lock()
    stream_cleaned = False

    async def cleanup_stream() -> None:
        nonlocal stream_cleaned
        async with cleanup_lock:
            if stream_cleaned:
                return
            stream_cleaned = True
            try:
                await circuit_lease.abandon()
            finally:
                try:
                    await upstream.aclose()
                finally:
                    await backend_lease.release()

    async def relay_chunks() -> AsyncIterator[bytes]:
        try:
            yield first_chunk
            async for chunk in stream_iterator:
                yield chunk
        except httpx.HTTPError:
            await backend_pool.mark_unhealthy(backend)
            await circuit_lease.fail()
            yield (
                b'data: {"error":{"message":"The backend stream failed.",'
                b'"type":"upstream_error","code":"upstream_stream_error"}}\n\n'
            )
        else:
            await circuit_lease.succeed()
        finally:
            await cleanup_stream()

    return StreamingResponse(
        relay_chunks(),
        status_code=upstream.status_code,
        headers=upstream_headers(upstream, backend),
        background=BackgroundTask(cleanup_stream),
    )
