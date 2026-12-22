"""Scores name merchants and amounts, so reading them needs the analyst login."""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.auth import AnalystAuth
from app.main import app as real_app


def _app():
    a = FastAPI()
    a.add_middleware(AnalystAuth, open_paths=["/health"])
    a.get("/scores")(lambda: [])
    a.get("/health")(lambda: {"status": "UP"})
    return TestClient(a)


def test_scores_need_the_token(monkeypatch):
    monkeypatch.setenv("ANALYST_TOKEN", "s3cret")
    c = _app()
    assert c.get("/scores").status_code == 401
    assert c.get("/scores", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert c.get("/scores", headers={"Authorization": "Bearer s3cret"}).status_code == 200
    assert c.get("/scores", auth=("anyone", "s3cret")).status_code == 200
    assert c.get("/health").status_code == 200


def test_no_token_means_closed(monkeypatch):
    monkeypatch.delenv("ANALYST_TOKEN", raising=False)
    assert _app().get("/scores").status_code == 503


def test_the_real_service_uses_it():
    assert any(m.cls is AnalystAuth for m in real_app.user_middleware)
