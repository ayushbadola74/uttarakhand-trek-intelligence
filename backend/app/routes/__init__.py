"""API route modules."""

from app.routes.health import router as health_router
from app.routes.treks import router as treks_router

__all__ = ["health_router", "treks_router"]
