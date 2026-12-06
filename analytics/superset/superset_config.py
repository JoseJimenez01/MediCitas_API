from __future__ import annotations

import os
from pathlib import Path

from flask import Flask, Response, jsonify, request

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET__SQLALCHEMY_DATABASE_URI"]
CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
RESULTS_BACKEND = None
FEATURE_FLAGS = {
    "GLOBAL_ASYNC_QUERIES": False,
    "DASHBOARD_RBAC": True,
}
CONTROL = Path(os.environ.get("MEDICITAS_CONTROL", "/opt/medicitas/control"))


def is_data_request() -> bool:
    path = request.path.rstrip("/")
    return (
        (path.startswith("/api/v1/chart/") and "/data" in path)
        or path.startswith("/api/v1/datasource/")
        or path in {"/superset/explore_json", "/superset/sqllab", "/superset/results"}
        or path.startswith("/api/v1/sqllab/")
    )


def FLASK_APP_MUTATOR(app: Flask) -> None:
    @app.before_request
    def block_data_during_publication() -> tuple[Response, int] | None:
        if is_data_request() and (
            not (CONTROL / "queries.lock").is_file()
            or (CONTROL / "publishing.json").exists()
        ):
            return jsonify(message="Publicación del warehouse en curso."), 503
        return None

    @app.after_request
    def prevent_cache(response: Response) -> Response:
        if is_data_request():
            response.headers["Cache-Control"] = "no-store"
        return response
