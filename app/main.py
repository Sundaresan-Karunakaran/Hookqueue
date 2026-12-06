from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.deliveries import router as deliveries_router
from app.api.destinations import router as destinations_router
from app.api.health import router as health_router
from app.api.ingest import router as ingest_router
from app.api.sources import router as sources_router
from app.database import engine


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None]:
    """Manage startup and graceful shutdown of shared database resources."""
    yield
    await engine.dispose()


app = FastAPI(
    title="Webhook Job Queue",
    description="Hookdeck-style webhook ingestion and delivery queue powered by PostgreSQL SKIP LOCKED.",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(health_router)
app.include_router(sources_router)
app.include_router(destinations_router)
app.include_router(ingest_router)
app.include_router(deliveries_router)
