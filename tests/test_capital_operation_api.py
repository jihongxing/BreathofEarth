import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

import main
from api.auth import hash_password
from api.routes import capital_operation_routes
from db.database import Database


def _report(portfolio_id="us", timestamp="2026-12-17T10:00:00Z"):
    return {
        "timestamp": timestamp,
        "as_of": timestamp,
        "portfolio_id": portfolio_id,
        "source": "capital_ledger_and_research_fixture",
        "status": "ATTENTION",
        "readonly": False,
        "trading_disabled": False,
        "live_execution_allowed": True,
        "live_leverage_approved": True,
        "human_review_required": False,
        "admission_status": "READY_FOR_HUMAN_REVIEW",
        "capital_summary": {"free": 400, "allocated": 300, "encumbered": 200, "frozen": 100},
        "capital_lots": [],
        "risk_assessment": {"status": "WARNING", "blockers": []},
        "strategies": {"cash_management": {"status": "PASS", "economic_pnl": 12.5}},
        "warnings": [],
    }


def _write(path, payload):
    path.write_text(json.dumps(payload), encoding="utf-8")


def _client():
    temp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    path = Path(temp.name)
    temp.close()
    db = Database(path)
    db.create_user(username="admin", password_hash=hash_password("pw"), role="admin", display_name="Admin")
    main.app.state.db = db
    client = TestClient(main.app)
    token = client.post("/api/auth/login", json={"username": "admin", "password": "pw"}).json()["access_token"]
    return client, path, {"Authorization": f"Bearer {token}"}


def test_missing_and_invalid_files_fail_closed(tmp_path):
    missing = capital_operation_routes.build_capital_operation_payload("us", shadow_dir=tmp_path)
    assert missing["status"] == "MISSING"
    assert missing["readonly"] is True
    assert missing["trading_disabled"] is True
    assert missing["capital_operation_shadow"]["admission_status"] == "NOT_APPROVED"

    file = tmp_path / "latest_capital_operation_shadow.json"
    file.write_text("{bad", encoding="utf-8")
    invalid = capital_operation_routes.build_capital_operation_payload("us", shadow_dir=tmp_path)
    assert invalid["status"] == "UNAVAILABLE"
    assert invalid["requires_attention"] is True


def test_fresh_report_is_normalized_as_readonly_and_stale_report_blocks(tmp_path):
    file = tmp_path / "latest_capital_operation_shadow.json"
    _write(file, _report())
    payload = capital_operation_routes.build_capital_operation_payload(
        "us", shadow_dir=tmp_path, now=datetime(2026, 12, 17, 11, 0, tzinfo=timezone.utc)
    )
    assert payload["status"] == "ATTENTION"
    report = payload["capital_operation_shadow"]
    assert report["readonly"] is True
    assert report["trading_disabled"] is True
    assert report["live_execution_allowed"] is False
    assert report["live_leverage_approved"] is False
    assert report["admission_status"] == "NOT_APPROVED"
    assert report["capital_summary"]["encumbered"] == 200

    stale = capital_operation_routes.build_capital_operation_payload(
        "us", shadow_dir=tmp_path, now=datetime(2026, 12, 19, 11, 0, tzinfo=timezone.utc)
    )
    assert stale["status"] == "STALE"
    assert stale["stale_report"] is True
    assert stale["requires_attention"] is True


def test_portfolio_mismatch_and_future_report_fail_closed(tmp_path):
    file = tmp_path / "latest_capital_operation_shadow.json"
    _write(file, _report(portfolio_id="other"))
    mismatch = capital_operation_routes.build_capital_operation_payload("us", shadow_dir=tmp_path)
    assert mismatch["status"] == "UNAVAILABLE"

    _write(file, _report(timestamp="2026-12-18T10:00:00Z"))
    future = capital_operation_routes.build_capital_operation_payload(
        "us", shadow_dir=tmp_path, now=datetime(2026, 12, 17, 10, 0, tzinfo=timezone.utc)
    )
    assert future["status"] == "UNAVAILABLE"
    assert future["requires_attention"] is True

    malformed = _report()
    malformed.pop("capital_summary")
    _write(file, malformed)
    invalid_shape = capital_operation_routes.build_capital_operation_payload("us", shadow_dir=tmp_path)
    assert invalid_shape["status"] == "UNAVAILABLE"


def test_endpoint_requires_auth_and_returns_readonly_payload(monkeypatch, tmp_path):
    _write(tmp_path / "latest_capital_operation_shadow.json", _report())
    monkeypatch.setattr(capital_operation_routes, "DEFAULT_SHADOW_DIR", tmp_path)
    client, db_path, headers = _client()
    try:
        assert client.get("/api/capital-operations/us").status_code == 401
        response = client.get("/api/capital-operations/us", headers=headers)
        assert response.status_code == 200, response.text
        payload = response.json()
        assert payload["readonly"] is True
        assert payload["trading_disabled"] is True
        assert payload["live_execution_allowed"] is False
        assert payload["live_leverage_approved"] is False
        assert payload["capital_operation_shadow"]["strategies"]["cash_management"]["economic_pnl"] == 12.5
    finally:
        client.close()
        db_path.unlink(missing_ok=True)
