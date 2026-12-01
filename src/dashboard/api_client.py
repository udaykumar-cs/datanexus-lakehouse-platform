"""
DataNexus AI - FastAPI Client for Streamlit Dashboard Integration
Routes dashboard requests through the FastAPI Security Gateway using OAuth2 Bearer JWT tokens.
"""
import os
from pathlib import Path
import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent.parent
load_dotenv(BASE_DIR / ".env", override=True)

API_BASE_URL = os.getenv("DATANEXUS_API_URL", "http://127.0.0.1:8000")


def get_demo_role_credentials(role: str):
    """Loads optional local demo credentials from environment (.env), never from source code."""
    load_dotenv(BASE_DIR / ".env", override=True)
    pwd = (os.getenv(f"DEMO_{role.upper()}_PASSWORD") or "").strip()
    if not pwd:
        return None
    return (role, pwd)


def check_api_health() -> dict:
    """Checks FastAPI gateway health endpoint."""
    try:
        resp = requests.get(f"{API_BASE_URL}/api/v1/health", timeout=5.0)
        if resp.status_code == 200:
            data = resp.json()
            data["gateway_online"] = True
            return data
        return {"gateway_online": False, "status": f"HTTP {resp.status_code}"}
    except Exception as exc:
        return {"gateway_online": False, "status": "OFFLINE", "error": str(exc)}


def login_api(username: str, password: str) -> dict:
    """Authenticates via /api/v1/auth/token and returns JWT token + role metadata."""
    try:
        resp = requests.post(
            f"{API_BASE_URL}/api/v1/auth/token",
            data={"username": username, "password": password},
            timeout=5,
        )
        if resp.status_code == 200:
            body = resp.json()
            return {"ok": True, **body}
        detail = resp.json().get("detail", resp.text) if resp.headers.get("content-type", "").startswith("application/json") else resp.text
        return {"ok": False, "status_code": resp.status_code, "error": detail}
    except Exception as exc:
        return {"ok": False, "status_code": 0, "error": f"FastAPI Gateway unreachable: {exc}"}


def _auth_headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"} if token else {}


def _handle_response(resp: requests.Response) -> dict:
    try:
        payload = resp.json()
    except Exception:
        payload = {"detail": resp.text}

    if resp.status_code == 200:
        return {"ok": True, "status_code": 200, "data": payload}
    return {
        "ok": False,
        "status_code": resp.status_code,
        "error": payload.get("detail", f"HTTP {resp.status_code}"),
    }


def trigger_pipeline_via_api(token: str, event_count: int, anomaly_ratio: float) -> dict:
    """Triggers end-to-end pipeline via FastAPI (Requires 'admin' role)."""
    try:
        resp = requests.post(
            f"{API_BASE_URL}/api/v1/pipeline/trigger",
            json={"event_count": event_count, "anomaly_ratio": anomaly_ratio},
            headers=_auth_headers(token),
            timeout=60,
        )
        return _handle_response(resp)
    except Exception as exc:
        return {"ok": False, "status_code": 0, "error": f"FastAPI Gateway unreachable: {exc}"}


def resolve_anomaly_via_api(token: str, alert_id: int) -> dict:
    """Resolves an anomaly alert via FastAPI (Requires 'admin' role)."""
    try:
        resp = requests.post(
            f"{API_BASE_URL}/api/v1/anomalies/{int(alert_id)}/resolve",
            headers=_auth_headers(token),
            timeout=10,
        )
        return _handle_response(resp)
    except Exception as exc:
        return {"ok": False, "status_code": 0, "error": f"FastAPI Gateway unreachable: {exc}"}


def query_rag_via_api(token: str, question: str) -> dict:
    """Queries Lakehouse RAG via FastAPI (Requires 'analyst' or 'admin' role)."""
    try:
        resp = requests.post(
            f"{API_BASE_URL}/api/v1/rag/query",
            json={"question": question},
            headers=_auth_headers(token),
            timeout=30,
        )
        return _handle_response(resp)
    except Exception as exc:
        return {"ok": False, "status_code": 0, "error": f"FastAPI Gateway unreachable: {exc}"}


def get_auth_me(token: str) -> dict:
    """Fetches caller RBAC profile and allowed actions from FastAPI."""
    try:
        resp = requests.get(
            f"{API_BASE_URL}/api/v1/auth/me",
            headers=_auth_headers(token),
            timeout=5,
        )
        return _handle_response(resp)
    except Exception as exc:
        return {"ok": False, "status_code": 0, "error": f"FastAPI Gateway unreachable: {exc}"}
