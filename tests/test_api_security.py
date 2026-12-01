"""
DataNexus AI - Phase 9 Comprehensive Security & RBAC Matrix Test Suite
Verifies OAuth2 JWT issuance, tampered/missing token rejection (401),
and strict AWS IAM-equivalent RBAC enforcement across all 3 roles (viewer, analyst, admin)
for every single protected endpoint.
"""
import os
import sys
import subprocess
from datetime import timedelta
from pathlib import Path
import jwt as pyjwt
from dotenv import load_dotenv
from fastapi.testclient import TestClient

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

load_dotenv(BASE_DIR / ".env", override=True)

from src.api.main import app
from src.api.auth import create_access_token

client = TestClient(app)


def _env_password(role: str) -> str:
    pwd = (os.getenv(f"DEMO_{role.upper()}_PASSWORD") or "").strip()
    assert pwd, f"Missing DEMO_{role.upper()}_PASSWORD in .env for security regression test."
    return pwd


def get_token(username: str, password: str) -> str:
    resp = client.post("/api/v1/auth/token", data={"username": username, "password": password})
    assert resp.status_code == 200, f"Login failed for {username}: {resp.text}"
    return resp.json()["access_token"]


def test_public_endpoints():
    for path in ["/", "/api/v1/health", "/api/v1/aws-mapping"]:
        r = client.get(path)
        assert r.status_code == 200, f"Public endpoint {path} failed with {r.status_code}"
    health_data = client.get("/api/v1/health").json()
    assert "topics" not in health_data["services"]["kafka_broker"], "Public health should not expose topic list"
    # Verify CORS does not reflect untrusted origins
    cors_resp = client.options("/api/v1/health", headers={"Origin": "https://evil.example.com", "Access-Control-Request-Method": "GET"})
    assert cors_resp.headers.get("access-control-allow-origin") != "*"
    assert cors_resp.headers.get("access-control-allow-origin") != "https://evil.example.com"
    print("✓ Public endpoints, sanitized health telemetry, and strict CORS policy verified.")


def test_jwt_secret_required_fail_closed():
    """Verify auth module refuses to start without a >=32 char JWT_SECRET_KEY (no static/random fallback)."""
    for bad_secret in ["", "too_short_secret"]:
        stripped_env = {k: v for k, v in os.environ.items() if k != "JWT_SECRET_KEY"}
        stripped_env["JWT_SECRET_KEY"] = bad_secret
        res = subprocess.run(
            [sys.executable, "-c", "import src.api.auth"],
            capture_output=True,
            text=True,
            cwd=str(BASE_DIR),
            env=stripped_env,
        )
        assert res.returncode != 0, "Expected RuntimeError when JWT_SECRET_KEY is empty or < 32 chars!"
        assert "JWT_SECRET_KEY must be set" in res.stderr
    print("✓ Auth module fails closed when JWT_SECRET_KEY is empty or weak (< 32 chars).")


def test_invalid_and_tampered_auth():
    # 1. Wrong password rejected
    r = client.post("/api/v1/auth/token", data={"username": "admin", "password": "WrongInvalidPassword!123"})
    assert r.status_code == 401, f"Expected 401 for rejected password, got {r.status_code}"

    # 2. Expired token rejected
    exp_tok = create_access_token(data={"sub": "admin", "role": "admin"}, expires_delta=timedelta(minutes=-5))
    r_exp = client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {exp_tok}"})
    assert r_exp.status_code == 401

    # 3. Wrong secret & alg=none forged tokens rejected
    forged_tok = pyjwt.encode({"sub": "admin", "role": "admin"}, "wrong-secret-key-at-least-32-bytes", algorithm="HS256")
    assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {forged_tok}"}).status_code == 401
    alg_none_tok = pyjwt.encode({"sub": "admin", "role": "admin"}, "", algorithm="none")
    assert client.get("/api/v1/auth/me", headers={"Authorization": f"Bearer {alg_none_tok}"}).status_code == 401

    # 4. Tampered Bearer JWT on every protected endpoint
    bad_headers = {"Authorization": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhZG1pbiIsInJvbGUiOiJhZG1pbiJ9.TAMPERED_SIG"}
    protected_calls = [
        ("GET", "/api/v1/auth/me", None),
        ("GET", "/api/v1/lakehouse/summary", None),
        ("GET", "/api/v1/lakehouse/gold/products", None),
        ("GET", "/api/v1/lakehouse/gold/customers", None),
        ("GET", "/api/v1/warehouse/metrics", None),
        ("GET", "/api/v1/anomalies", None),
        ("POST", "/api/v1/anomalies/999999/resolve", None),
        ("POST", "/api/v1/pipeline/trigger", {"event_count": 10, "anomaly_ratio": 0.1}),
        ("POST", "/api/v1/rag/query", {"question": "What are top fraud alerts?"}),
    ]
    for method, path, body in protected_calls:
        r_unauth = client.request(method, path, json=body)
        assert r_unauth.status_code == 401, f"Unauth {method} {path} expected 401, got {r_unauth.status_code}"
        r_bad = client.request(method, path, json=body, headers=bad_headers)
        assert r_bad.status_code == 401, f"Tampered JWT {method} {path} expected 401, got {r_bad.status_code}"

    print(f"✓ Unauthenticated and tampered JWT requests rejected with 401 across all {len(protected_calls)} protected endpoints.")


def test_full_rbac_matrix():
    tokens = {
        role: get_token(role, _env_password(role))
        for role in ["viewer", "analyst", "admin"]
    }
    headers = {role: {"Authorization": f"Bearer {tok}"} for role, tok in tokens.items()}

    # Matrix: (method, path, payload, expected_status_by_role)
    # Note: /anomalies/999999/resolve returns 403 for viewer/analyst (blocked at RBAC dependency)
    #       and 404 for admin (passes RBAC, executes DB lookup for non-existent ID without mutating real alerts).
    matrix = [
        ("GET",  "/api/v1/auth/me",                    None,                                         {"viewer": 200, "analyst": 200, "admin": 200}),
        ("GET",  "/api/v1/lakehouse/summary",          None,                                         {"viewer": 200, "analyst": 200, "admin": 200}),
        ("GET",  "/api/v1/lakehouse/gold/products",    None,                                         {"viewer": 403, "analyst": 200, "admin": 200}),
        ("GET",  "/api/v1/lakehouse/gold/customers",   None,                                         {"viewer": 403, "analyst": 200, "admin": 200}),
        ("GET",  "/api/v1/warehouse/metrics",          None,                                         {"viewer": 403, "analyst": 200, "admin": 200}),
        ("GET",  "/api/v1/anomalies",                  None,                                         {"viewer": 403, "analyst": 200, "admin": 200}),
        ("POST", "/api/v1/rag/query",                  {"question": "Which products earn the most?"}, {"viewer": 403, "analyst": 200, "admin": 200}),
        ("POST", "/api/v1/anomalies/999999/resolve",   None,                                         {"viewer": 403, "analyst": 403, "admin": 404}),
        ("POST", "/api/v1/pipeline/trigger",           {"event_count": 10, "anomaly_ratio": 0.1},    {"viewer": 403, "analyst": 403, "admin": 200}),
    ]

    print("\n--- RBAC Access Matrix Verification ---")
    for method, path, payload, expected in matrix:
        row_results = []
        for role in ["viewer", "analyst", "admin"]:
            r = client.request(method, path, json=payload, headers=headers[role])
            assert r.status_code == expected[role], (
                f"RBAC mismatch on {method} {path} for role '{role}': "
                f"expected {expected[role]}, got {r.status_code} ({r.text})"
            )
            row_results.append(f"{role}={r.status_code}")
        print(f"  {method:4s} {path:34s} -> {', '.join(row_results)}")

    print("✅ All 27 Role x Endpoint permission checks passed!")


if __name__ == "__main__":
    print("=" * 65)
    print("DataNexus AI - Full Multi-Role Security & RBAC Matrix Suite")
    print("=" * 65)
    test_public_endpoints()
    test_jwt_secret_required_fail_closed()
    test_invalid_and_tampered_auth()
    test_full_rbac_matrix()
    print("\n🎉 ALL SECURITY & RBAC MATRIX TESTS PASSED!")
