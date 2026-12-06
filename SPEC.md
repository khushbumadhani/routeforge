# RouteForge: Multi-Tenant LLM Inference Gateway (MVP)

## 1. Overview
RouteForge is an OpenAI-compatible LLM gateway. Client apps (tenants) call one
endpoint. The gateway authenticates the tenant, rate-limits them, routes the
request to the least-busy model backend, fails over if a backend breaks,
streams tokens back, and records usage and metrics.

Backends in this MVP are MOCK servers (no GPU needed). The project measures the
gateway (overhead, routing, failover), not model quality.

## 2. Tech stack
Python 3.11, FastAPI, httpx (async), Redis 7 (Lua scripts), PostgreSQL 16
(asyncpg), prometheus-client, Locust, Docker Compose.

## 3. Repo structure
routeforge/
├── docker-compose.yml
├── SPEC.md
├── README.md
├── mock_backend/   (app.py, requirements.txt, Dockerfile)
├── gateway/
│   ├── main.py            # FastAPI app, endpoints
│   ├── config.py          # env vars and settings
│   ├── auth.py            # API-key auth
│   ├── ratelimit.py       # Redis token bucket (Lua)
│   ├── router.py          # backend selection
│   ├── circuit.py         # circuit breaker + health checks
│   ├── usage.py           # Postgres usage logging
│   ├── metrics.py         # Prometheus metrics
│   ├── db.py              # asyncpg pool + schema init
│   ├── requirements.txt
│   └── Dockerfile
└── loadtest/locustfile.py

## 4. Build order
Implement ONE step at a time. Stop after each step so I can test it.

### Step 1: Mock backend (mock_backend/)
A fake LLM server that imitates an OpenAI-compatible model.
- POST /v1/chat/completions
  - stream=true: SSE chunks in OpenAI format
    (`data: {"object":"chat.completion.chunk","choices":[{"delta":{"content":"word "}}]}`),
    ending with a finish_reason="stop" chunk and `data: [DONE]`.
  - stream=false: full OpenAI-style JSON response including a `usage` block.
  - Random response length of 30 to 80 tokens, using fake words.
- GET /health: 200 {"status":"ok"} normally, 503 when marked down.
- POST /admin/down/{true|false}: toggles a simulated crash. While down, the
  chat endpoint returns 500 and /health returns 503.
- Env vars: BACKEND_NAME, TOKEN_DELAY_MS (default 40; actual delay is randomized
  by +/-50% per token), FAIL_RATE (probability 0 to 1 of a random 500).
- Include requirements.txt (fastapi, uvicorn[standard]) and a Dockerfile
  (python:3.11-slim, port 8000).

### Step 2: Gateway core with streaming (gateway/)
A basic proxy; no auth or limits yet.
- POST /v1/chat/completions: forward the body to a backend and return the
  response. Support streaming (relay chunks as they arrive, no buffering) and
  non-streaming.
- GET /health: {"status":"ok"}.
- BACKENDS env var: comma-separated base URLs. Use simple round-robin for now.
- One shared httpx.AsyncClient created in FastAPI lifespan, with a connect
  timeout of 3s and a read timeout of 60s.
- Include requirements.txt (fastapi, uvicorn[standard], httpx, redis, asyncpg,
  prometheus-client) and a Dockerfile (python:3.11-slim, port 9000).

### Step 3: Docker Compose
- Services: mock1, mock2 (TOKEN_DELAY_MS=40), mock3 (TOKEN_DELAY_MS=80, slower
  on purpose), redis:7-alpine, postgres:16-alpine
  (user/password rf, db routeforge), and gateway (port 9000:9000).
- Gateway env: BACKENDS=http://mock1:8000,http://mock2:8000,http://mock3:8000,
  REDIS_URL, DATABASE_URL.
- `docker compose up --build` must start everything.
- Test: `curl -N http://localhost:9000/v1/chat/completions -H "Content-Type: application/json" -d '{"model":"chat-small","stream":true,"messages":[{"role":"user","content":"hi"}]}'`
  must print tokens one by one, ending with `data: [DONE]`.

### Step 4: API-key authentication (auth.py, db.py)
- Header: Authorization: Bearer <api_key>
- Store SHA-256 hashes of keys, never plaintext.
- Tables: tenants(id, name, rpm_limit, created_at),
  api_keys(id, tenant_id, key_hash, status, created_at).
- Seed 3 tenants (tenant_a, tenant_b, tenant_c) on startup with known demo keys.
- Missing or invalid key: 401 with OpenAI-style JSON error.
- Implement as a FastAPI dependency returning the tenant object.
- Cache key lookups in Redis for 60s.

### Step 5: Rate limiting (ratelimit.py)
- Token bucket per tenant as an ATOMIC Redis Lua script.
- Key: rl:{tenant_id}:rpm (hash fields: tokens, last_refill_ts).
- Capacity = tenant.rpm_limit, refill rate = rpm_limit / 60 per second.
- Each request costs 1 token. Use Redis TIME inside the script, not client time.
- If denied: HTTP 429, Retry-After header (seconds), OpenAI-style error body.
- One throttled tenant must not affect other tenants.

### Step 6: Usage logging (usage.py)
- Table usage_events(id, tenant_id, backend, model, prompt_tokens,
  completion_tokens, latency_ms, ttft_ms, status, ts).
- Write AFTER the response completes, via a background task or asyncio queue,
  so DB writes never block the request path.
- Use the backend `usage` block if present; otherwise estimate by counting
  streamed chunks.

### Step 7: Least-in-flight routing (router.py)
- Store per-backend in-flight counts in the Redis hash
  `gateway:backend:inflight`, keyed by backend URL.
- Atomically select and increment the least-busy healthy backend; rotate ties.
- Decrement in a `finally` block (also on client disconnect and errors).
- Strategy interface so round-robin can be swapped in for benchmarking
  (env ROUTING_STRATEGY=least_inflight|round_robin; default: least_inflight).

### Step 8: Health checks, circuit breaker, failover (circuit.py)
- Per-backend states: CLOSED, OPEN, HALF_OPEN.
- Store circuit state and half-open probe ownership in Redis atomically.
- Open after N consecutive failures (default 5), stay OPEN for a cooldown
  (default 10s), then HALF_OPEN allows 1 probe request. Success closes the
  circuit; failure re-opens it.
- Failure = connection error, timeout, or HTTP 5xx.
- Background task polls each backend's /health every 5s.
- Failover: if a backend fails BEFORE the first byte is sent to the client,
  retry on the next-best backend (max 2 retries). After streaming has started,
  do NOT retry; end the stream with an error chunk.
- On client disconnect, cancel the upstream request.
- If no backend is available: return 503 quickly.
- Skip backends whose circuit is OPEN when routing.

### Step 9: Prometheus metrics (metrics.py)
- GET /metrics exposing:
  - gateway_requests_total{tenant, backend, status}
  - gateway_request_latency_seconds (histogram)
  - gateway_ttft_seconds (histogram)
  - gateway_backend_inflight{backend} (gauge)
  - gateway_circuit_state{backend} (0 closed, 1 open, 2 half-open)
  - gateway_rate_limited_total{tenant}
- Also GET /v1/models and GET /admin/backends (health, circuit state, in-flight).

### Step 10: Load tests (loadtest/locustfile.py)
- Locust users use different tenant keys and send streaming chat requests.
- Scenarios: (1) gateway overhead vs calling a mock directly, (2) round-robin
  vs least-in-flight with one slow backend, (3) kill one backend mid-test and
  measure error rate and recovery time, (4) one tenant spams while others stay
  unaffected.
- Report req/s, P50/P95/P99 latency, error rate.

### Step 11: README
Architecture diagram, how to run, benchmark results table, design decisions,
and "what I'd change at 10x scale". State clearly that backends are simulated.

## 5. Config (env vars)
BACKENDS, REDIS_URL, DATABASE_URL, ROUTING_STRATEGY, CB_FAILURE_THRESHOLD,
CB_COOLDOWN_SECONDS, HEALTH_CHECK_INTERVAL, UPSTREAM_TIMEOUT.

## 6. Coding rules
- Fully async; never block the event loop.
- Type hints everywhere; small functions; one module per concern.
- One shared httpx.AsyncClient and one asyncpg pool, created in FastAPI lifespan.
- Errors use OpenAI-style JSON: {"error": {"message", "type", "code"}}.
- No secrets in code; use env vars.
- Short docstrings explaining WHY for the Lua script, circuit breaker, and
  in-flight counter logic.

## 7. Acceptance criteria
- Step 3: streaming curl works through the gateway on all 3 mocks.
- Step 4: no key gives 401; valid key gives a streamed response.
- Step 5: spamming one tenant gives 429 with Retry-After; others unaffected.
- Step 6: usage_events rows appear after requests.
- Step 7: the slow mock receives fewer requests than the others.
- Step 8: taking one mock down during load gives (almost) no user errors; the
  circuit opens; the backend is reused after recovery.
- Step 9: /metrics shows live counters and histograms.
- Whole project starts with `docker compose up --build`.