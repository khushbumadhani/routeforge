import os


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://rf:rf@localhost:5432/routeforge",
)
ROUTING_STRATEGY = os.getenv("ROUTING_STRATEGY", "least_inflight").strip().lower()
if ROUTING_STRATEGY not in {"least_inflight", "round_robin"}:
    raise ValueError(
        "ROUTING_STRATEGY must be 'least_inflight' or 'round_robin'"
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
