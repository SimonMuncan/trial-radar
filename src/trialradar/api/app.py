"""FastAPI application factory. Routers are added here as features land.

Adapters are built here (not in a lifespan hook): Mangum runs with lifespan off,
and building them in the factory makes missing settings fail at startup in both
uvicorn and Lambda.
"""

from fastapi import FastAPI

from trialradar.api.access_log import AccessLogMiddleware
from trialradar.api.deps import init_dependencies
from trialradar.api.errors import register_error_handlers
from trialradar.api.routers import admin_bundles, auth, bundles, health, topics


def create_app() -> FastAPI:
    init_dependencies()
    app = FastAPI(
        title="TrialRadar",
        version="0.1.0",
        description="Versioned clinical trial data with AI summaries.",
    )
    register_error_handlers(app)
    app.add_middleware(AccessLogMiddleware)
    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(topics.router)
    app.include_router(bundles.router)
    app.include_router(admin_bundles.router)
    return app
