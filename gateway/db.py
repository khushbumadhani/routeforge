from hashlib import sha256

import asyncpg


DEMO_TENANTS = (
    ("tenant_a", "Tenant A", 60, "rf_demo_tenant_a"),
    ("tenant_b", "Tenant B", 30, "rf_demo_tenant_b"),
    ("tenant_c", "Tenant C", 10, "rf_demo_tenant_c"),
)


def hash_api_key(api_key: str) -> str:
    return sha256(api_key.encode("utf-8")).hexdigest()


async def initialize_database(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as connection:
        async with connection.transaction():
            await connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tenants (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    rpm_limit INTEGER NOT NULL CHECK (rpm_limit > 0),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
            await connection.execute(
                """
                CREATE TABLE IF NOT EXISTS api_keys (
                    id BIGSERIAL PRIMARY KEY,
                    tenant_id TEXT NOT NULL REFERENCES tenants(id),
                    key_hash CHAR(64) NOT NULL UNIQUE,
                    status TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'revoked')),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )

            for tenant_id, name, rpm_limit, api_key in DEMO_TENANTS:
                await connection.execute(
                    """
                    INSERT INTO tenants (id, name, rpm_limit)
                    VALUES ($1, $2, $3)
                    ON CONFLICT (id) DO UPDATE
                    SET name = EXCLUDED.name, rpm_limit = EXCLUDED.rpm_limit
                    """,
                    tenant_id,
                    name,
                    rpm_limit,
                )
                await connection.execute(
                    """
                    INSERT INTO api_keys (tenant_id, key_hash, status)
                    VALUES ($1, $2, 'active')
                    ON CONFLICT (key_hash) DO UPDATE
                    SET tenant_id = EXCLUDED.tenant_id, status = 'active'
                    """,
                    tenant_id,
                    hash_api_key(api_key),
                )
