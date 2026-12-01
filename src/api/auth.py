"""
DataNexus AI - Authentication & Role-Based Access Control (RBAC)
Architecture Mapping: AWS Cognito User Pools + AWS IAM Policies
Zero-Cost Local Implementation: HMAC-SHA256 JWT + Bcrypt Password Hashing + FastAPI Security Dependencies
"""
import os
import sys
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Optional, List
import jwt
from passlib.context import CryptContext
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

load_dotenv(BASE_DIR / ".env")

# Configuration — fail closed if JWT_SECRET_KEY is missing or weak
JWT_SECRET_KEY = (os.getenv("JWT_SECRET_KEY") or "").strip()
if len(JWT_SECRET_KEY) < 32:
    raise RuntimeError(
        "JWT_SECRET_KEY must be set in environment configuration (minimum 32 characters)."
    )

JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("ACCESS_TOKEN_EXPIRE_MINUTES", 60))

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token")

# ==========================================
# PYDANTIC SCHEMAS
# ==========================================
class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in_minutes: int
    user_id: str
    role: str
    aws_iam_equivalent: str

class UserProfile(BaseModel):
    username: str
    role: str
    is_active: bool
    allowed_actions: List[str]

# ==========================================
# ENVIRONMENT-PROVISIONED USER REPOSITORY (AWS COGNITO SIMULATION)
# Only bcrypt password hashes are loaded from environment configuration.
# ==========================================
def _load_users_from_env() -> dict:
    role_specs = [
        ("admin", "AUTH_ADMIN_HASH", ["read:all", "write:pipeline", "write:alerts", "rag:query", "admin:all"]),
        ("analyst", "AUTH_ANALYST_HASH", ["read:lakehouse", "read:warehouse", "read:anomalies", "rag:query"]),
        ("viewer", "AUTH_VIEWER_HASH", ["read:telemetry", "read:health"]),
    ]
    users = {}
    for role, env_var, actions in role_specs:
        pw_hash = (os.getenv(env_var) or "").strip()
        users[role] = {
            "username": role,
            "hashed_password": pw_hash,
            "role": role,
            "is_active": pw_hash.startswith("$2"),
            "allowed_actions": actions,
        }
    return users


USERS_DB = _load_users_from_env()

# ==========================================
# HELPER FUNCTIONS
# ==========================================
def verify_password(plain_password: str, hashed_password: str) -> bool:
    if not hashed_password or not plain_password:
        return False
    return pwd_context.verify(plain_password, hashed_password)

def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    to_encode = data.copy()
    expire = datetime.now(timezone.utc) + (expires_delta or timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES))
    to_encode.update({"exp": expire, "iat": datetime.now(timezone.utc)})
    encoded_jwt = jwt.encode(to_encode, JWT_SECRET_KEY, algorithm=JWT_ALGORITHM)
    return encoded_jwt

def authenticate_user(username: str, password: str) -> Optional[dict]:
    user = USERS_DB.get(username)
    if not user or not user.get("is_active"):
        return None
    if not verify_password(password, user.get("hashed_password", "")):
        return None
    return user

# ==========================================
# FASTAPI DEPENDENCIES (AWS IAM POLICY ENFORCEMENT)
# ==========================================
async def get_current_user(token: str = Depends(oauth2_scheme)) -> dict:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials or token expired.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET_KEY, algorithms=[JWT_ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
    except jwt.PyJWTError:
        raise credentials_exception

    user = USERS_DB.get(username)
    if user is None or not user.get("is_active"):
        raise credentials_exception
    return user

def require_roles(allowed_roles: List[str]):
    """Enforces Role-Based Access Control (RBAC) mimicking AWS IAM Least Privilege."""
    def role_checker(current_user: dict = Depends(get_current_user)):
        user_role = current_user.get("role", "viewer")
        if user_role not in allowed_roles:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Access denied: Role '{user_role}' lacks required permissions. Requires one of: {allowed_roles}."
            )
        return current_user
    return role_checker
