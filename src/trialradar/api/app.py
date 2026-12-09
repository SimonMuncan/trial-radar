"""FastAPI application factory. Routers are added here as features land."""

from fastapi import FastAPI

from trialradar.api.errors import register_error_handlers
from trialradar.api.routers import auth, health


def create_app() -> FastAPI:
    app = FastAPI(
        title="TrialRadar",
        version="0.1.0",
        description="Versioned clinical trial data with AI summaries.",
    )
    register_error_handlers(app)
    app.include_router(health.router)
    app.include_router(auth.router)
    return app
