import json
from dataclasses import asdict, dataclass
from typing import Annotated

import asyncpg
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis

from db import hash_api_key


AUTH_CACHE_TTL_SECONDS = 60
bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class Tenant:
    id: str
    name: str
    rpm_limit: int


async def require_tenant(
    request: Request,
    credentials: Annotated[
        HTTPAuthorizationCredentials | None,
        Depends(bearer_scheme),
    ],
) -> Tenant:
    if credentials is None or not credentials.credentials:
        raise HTTPException(
            status_code=401,
            detail="Missing or invalid API key",
            headers={"WWW-Authenticate": "Bearer"},
        )

    key_hash = hash_api_key(credentials.credentials)
    cache_key = f"auth:tenant:{key_hash}"
    redis_client: Redis = request.app.state.redis_client
    cached_tenant = await redis_client.get(cache_key)
    if cached_tenant is not None:
        tenant_data = json.loads(cached_tenant)
        return Tenant(**tenant_data)

    db_pool: asyncpg.Pool = request.app.state.db_pool
    row = await db_pool.fetchrow(
        """
        SELECT tenants.id, tenants.name, tenants.rpm_limit
        FROM api_keys
        JOIN tenants ON tenants.id = api_keys.tenant_id
        WHERE api_keys.key_hash = $1 AND api_keys.status = 'active'
        """,
        key_hash,
    )
    if row is None:
        raise HTTPException(
            status_code=401,
            detail="Missing or invalid API key",
            headers={"WWW-Authenticate": "Bearer"},
        )

    tenant = Tenant(
        id=row["id"],
        name=row["name"],
        rpm_limit=row["rpm_limit"],
    )
    await redis_client.set(
        cache_key,
        json.dumps(asdict(tenant)),
        ex=AUTH_CACHE_TTL_SECONDS,
    )
    return tenant
