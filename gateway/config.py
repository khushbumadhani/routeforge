import os


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://rf:rf@localhost:5432/routeforge",
)


def load_backends() -> tuple[str, ...]:
    configured_backends = os.getenv("BACKENDS", "http://localhost:8001")
    backends = tuple(
        backend.strip().rstrip("/")
        for backend in configured_backends.split(",")
        if backend.strip()
    )
    if not backends:
        raise ValueError("BACKENDS must contain at least one backend URL")
    return backends
