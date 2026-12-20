"""FastAPI entry point for Uttarakhand Trek Intelligence (Phase 1)."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.routes.health import router as health_router
from app.routes.treks import router as treks_router


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Application startup/shutdown lifecycle hook."""
    yield


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = get_settings()

    application = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description=(
            "Phase 1 foundation API for Uttarakhand Trek Intelligence. "
            "Prepared for PostgreSQL + PostGIS and Medallion data layers."
        ),
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
    )

    application.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @application.get("/", tags=["Root"])
    def root() -> dict[str, str]:
        return {
            "service": settings.app_name,
            "version": settings.app_version,
            "phase": "phase-1-foundation",
            "health": "/api/v1/health",
            "docs": "/docs",
        }

    # Health check exposed at both `/health` and `/api/v1/health`
    application.include_router(health_router)
    application.include_router(health_router, prefix="/api/v1")
    application.include_router(treks_router, prefix="/api/v1")

    return application


app = create_app()
