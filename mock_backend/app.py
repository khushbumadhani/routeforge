import asyncio
import json
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel


BACKEND_NAME = os.getenv("BACKEND_NAME", "mock-backend")
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "").rstrip("/")
TOKEN_DELAY_MS = int(os.getenv("TOKEN_DELAY_MS", "40"))
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))

if not 0 <= FAIL_RATE <= 1:
    raise ValueError("FAIL_RATE must be between 0 and 1")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    timeout = httpx.Timeout(120.0, connect=5.0)
    app.state.http_client = httpx.AsyncClient(timeout=timeout)
    try:
        yield
    finally:
        await app.state.http_client.aclose()


app = FastAPI(title=f"{BACKEND_NAME} chat backend", lifespan=lifespan)
is_down = False

FAKE_WORDS = (
    "route",
    "forge",
    "token",
    "async",
    "gateway",
    "model",
    "stream",
    "cache",
    "redis",
    "request",
)


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatCompletionRequest(BaseModel):
    model: str = "chat-small"
    stream: bool = False
    messages: list[ChatMessage]
    model_config = {"extra": "allow"}


def openai_error(message: str, code: str) -> dict[str, Any]:
    return {
        "error": {
            "message": message,
            "type": "server_error",
            "code": code,
        }
    }


def completion_id() -> str:
    return f"chatcmpl-{uuid.uuid4().hex}"


def generate_fake_response(request_body: ChatCompletionRequest) -> tuple[str, str]:
    model = request_body.model
    token_count = random.randint(30, 80)
    words = [random.choice(FAKE_WORDS) for _ in range(token_count)]
    return model, " ".join(words)


@app.get("/health")
async def health() -> JSONResponse:
    if is_down:
        return JSONResponse(
            status_code=503,
            content=openai_error("Backend is marked down", "backend_down"),
        )
    if OLLAMA_BASE_URL:
        try:
            response = await app.state.http_client.get(
                f"{OLLAMA_BASE_URL}/api/tags",
                timeout=5.0,
            )
            response.raise_for_status()
        except httpx.HTTPError:
            return JSONResponse(
                status_code=503,
                content=openai_error("Ollama is unavailable", "ollama_unavailable"),
            )
    return JSONResponse(
        content={
            "status": "ok",
            "backend": BACKEND_NAME,
            "engine": "ollama" if OLLAMA_BASE_URL else "mock",
        }
    )


@app.post("/admin/down/{down}")
async def set_down(down: bool) -> dict[str, Any]:
    global is_down
    is_down = down
    return {"backend": BACKEND_NAME, "down": is_down}


@app.post("/v1/chat/completions")
async def chat_completions(
    request_body: ChatCompletionRequest,
    request: Request,
) -> Response:
    if is_down:
        return JSONResponse(
            status_code=500,
            content=openai_error("Backend is marked down", "backend_down"),
        )

    if random.random() < FAIL_RATE:
        return JSONResponse(
            status_code=500,
            content=openai_error("Simulated backend failure", "simulated_failure"),
        )

    if OLLAMA_BASE_URL:
        client: httpx.AsyncClient = request.app.state.http_client
        upstream_request = client.build_request(
            "POST",
            f"{OLLAMA_BASE_URL}/v1/chat/completions",
            json=request_body.model_dump(),
            headers={"accept": request.headers.get("accept", "*/*")},
        )
        try:
            upstream = await client.send(
                upstream_request,
                stream=request_body.stream,
            )
        except httpx.TimeoutException:
            return JSONResponse(
                status_code=504,
                content=openai_error("Ollama request timed out", "ollama_timeout"),
            )
        except httpx.HTTPError:
            return JSONResponse(
                status_code=502,
                content=openai_error("Could not connect to Ollama", "ollama_error"),
            )

        content_type = upstream.headers.get("content-type")
        response_headers = {"content-type": content_type} if content_type else {}
        if not request_body.stream:
            return Response(
                content=upstream.content,
                status_code=upstream.status_code,
                headers=response_headers,
            )

        async def relay_chunks() -> AsyncIterator[bytes]:
            try:
                async for chunk in upstream.aiter_raw():
                    yield chunk
            finally:
                await upstream.aclose()

        return StreamingResponse(
            relay_chunks(),
            status_code=upstream.status_code,
            headers=response_headers,
        )

    model, response_text = generate_fake_response(request_body)
    stream = request_body.stream
    completion_tokens = len(response_text.split())
    last_message = request_body.messages[-1] if request_body.messages else None
    prompt_text = last_message.content if last_message is not None else ""
    prompt_tokens = max(1, len(prompt_text.split()))

    if not stream:
        return JSONResponse(
            content={
                "id": completion_id(),
                "object": "chat.completion",
                "created": int(time.time()),
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": response_text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            }
        )

    async def token_stream() -> AsyncIterator[str]:
        response_id = completion_id()
        created = int(time.time())
        words = response_text.split()

        for word in words:
            token_delay_seconds = random.uniform(
                TOKEN_DELAY_MS * 0.5,
                TOKEN_DELAY_MS * 1.5,
            ) / 1000
            await asyncio.sleep(token_delay_seconds)
            chunk = {
                "id": response_id,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": f"{word} "},
                        "finish_reason": None,
                    }
                ],
            }
            yield f"data: {json.dumps(chunk, separators=(',', ':'))}\n\n"

        final_chunk = {
            "id": response_id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {},
                    "finish_reason": "stop",
                }
            ],
        }
        yield f"data: {json.dumps(final_chunk, separators=(',', ':'))}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(token_stream(), media_type="text/event-stream")
