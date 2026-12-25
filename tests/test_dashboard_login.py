"""Every dashboard action that touches trades needs the password."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
import fake_mt5  # noqa: E402

fake = fake_mt5.install()
import dashboard  # noqa: E402

PWD = "test-only"
ACTIONS = ["/api/position/modify", "/api/position/close", "/api/position/close_all"]


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(dashboard, "mt5", fake)
    monkeypatch.setattr(dashboard, "_HAS_MT5", True)
    monkeypatch.setattr(dashboard, "DASHBOARD_PASSWORD", PWD)
    monkeypatch.setattr(dashboard, "DB_PATH", tmp_path / "none.db")
    monkeypatch.setattr(dashboard, "FLAG_PATH", tmp_path / "restart.flag")
    dashboard._login_failures.clear()
    fake.closes["GOLD"] = [2000.0]
    fake.positions = {7: fake_mt5.NS(ticket=7, symbol="GOLD", type=0, volume=0.01, sl=1990.0, tp=0.0,
                                     price_open=2000.0, price_current=2000.0, profit=1.0)}
    return dashboard.app.test_client()


def test_every_post_route_is_covered():
    posts = {r.rule for r in dashboard.app.url_map.iter_rules() if "POST" in r.methods}
    assert posts == {*ACTIONS, "/api/login", "/restart"}


@pytest.mark.parametrize("url", ACTIONS)
def test_refused_without_login(client, url):
    r = client.post(url, json={"ticket": "7", "sl": 1})
    assert r.status_code == 401 and r.json["login_required"]
    assert 7 in fake.positions and fake.positions[7].sl == 1990.0


def test_allowed_after_login(client):
    r = client.post("/api/login", json={"password": PWD})
    assert r.json["ok"]
    assert "SameSite=Strict" in r.headers["Set-Cookie"] and "HttpOnly" in r.headers["Set-Cookie"]
    assert client.post(ACTIONS[0], json={"ticket": "7", "sl": 1995, "tp": 0}).json["ok"]
    assert fake.positions[7].sl == 1995
    assert client.post(ACTIONS[1], json={"ticket": "7"}).json["ok"]
    assert fake.positions == {}


def test_guessing_is_locked_out(client):
    for _ in range(5):
        assert client.post("/api/login", json={"password": "x"}).status_code == 403
    assert "Too many" in client.post("/api/login", json={"password": PWD}).json["error"]


def test_no_password_set_refuses_everything(client, monkeypatch):
    monkeypatch.setattr(dashboard, "DASHBOARD_PASSWORD", "")
    assert client.post("/api/login", json={"password": ""}).status_code == 403
    client.post("/restart", data={"pwd": ""})
    assert not dashboard.FLAG_PATH.exists()


def test_restart_needs_password(client):
    client.post("/restart", data={"pwd": "wrong"})
    assert not dashboard.FLAG_PATH.exists()
    client.post("/restart", data={"pwd": PWD})
    assert dashboard.FLAG_PATH.exists()
