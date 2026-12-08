"""Lambda entry point for the API (API Gateway HTTP API → Mangum → FastAPI).

Locally the same app runs under uvicorn: `make dev`.
"""

from mangum import Mangum

from trialradar.api.app import create_app

app = create_app()
handler = Mangum(app, lifespan="off")
