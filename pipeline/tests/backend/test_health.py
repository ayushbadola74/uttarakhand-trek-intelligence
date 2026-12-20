"""Smoke tests for the Phase 1 FastAPI backend foundation."""

from __future__ import annotations

import sys
from pathlib import Path

from fastapi.testclient import TestClient

BACKEND_DIR = Path(__file__).resolve().parents[3] / "backend"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.main import app  # noqa: E402

client = TestClient(app)


def test_root_endpoint() -> None:
    response = client.get("/")
    assert response.status_code == 200
    payload = response.json()
    assert payload["phase"] == "phase-1-foundation"
    assert payload["health"] == "/api/v1/health"


def test_health_endpoint_root_and_v1() -> None:
    for path in ("/health", "/api/v1/health"):
        response = client.get(path)
        assert response.status_code == 200
        payload = response.json()
        assert payload["status"] == "ok"
        assert payload["phase"] == "phase-1-foundation"
        assert payload["raw_dataset_present"] is True
        assert payload["database"]["dialect"] == "postgresql+postgis"
        assert payload["database"]["srid"] == 4326


def test_treks_status_placeholder() -> None:
    response = client.get("/api/v1/treks/status")
    assert response.status_code == 200
    payload = response.json()
    assert payload["implemented"] is False
    assert payload["raw_source"] == "pipeline/data/raw/treks/Trek_100.csv"
