"""FastAPI application factory. Routers are added here as features land."""

from fastapi import FastAPI

from trialradar.api.routers import health


def create_app() -> FastAPI:
    app = FastAPI(
        title="TrialRadar",
        version="0.1.0",
        description="Versioned clinical trial data with AI summaries.",
    )
    app.include_router(health.router)
    return app
