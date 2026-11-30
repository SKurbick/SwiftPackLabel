import time
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt
from pydantic import BaseModel, Field, StrictStr, TypeAdapter

from src.auth import rpc
from src.auth.rpc_models import UserAccess
from src.auth.schema import Fbs1Permissions, UserId, UserResponse
from src.settings import settings


bearer_scheme = HTTPBearer(auto_error=False)
_required_jwt_claims = (
    "exp", "iss", "sub", "aud", "iat", "jti", "sid", "auth_time", "token_type", "authz_version",
)
_user_id = TypeAdapter(UserId)
NumericDate = Annotated[float, Field(strict=True, allow_inf_nan=False)]
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})


class AccessTokenClaims(BaseModel):
    sub: StrictStr
    user_id: UserId | None = None
    auth_schema_version: Literal[2, 3] = 2
    token_type: Literal["access"]
    authz_version: Annotated[int, Field(strict=True, ge=0)]
    sid: Annotated[StrictStr, Field(min_length=1)]
    exp: NumericDate
    iat: NumericDate
    auth_time: NumericDate

    def subject(self) -> int | UUID:
        if self.auth_schema_version == 3:
            return UUID(self.sub)
        if not self.sub.isascii() or not self.sub.isdecimal():
            raise ValueError("Invalid token subject")
        subject = _user_id.validate_python(int(self.sub))
        if self.user_id is not None and self.user_id != subject:
            raise ValueError("Inconsistent user ID")
        return subject


def _unauthenticated() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid authentication credentials or token",
        headers={"WWW-Authenticate": "Bearer"},
    )


def _auth_unavailable() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Authentication service unavailable",
    )


def _disabled() -> HTTPException:
    return HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="User account is disabled")


def _get_cookie_token(request: Request) -> str | None:
    token = request.cookies.get(settings.AUTH_ACCESS_COOKIE_NAME)
    if not token or request.method in _SAFE_METHODS:
        return token

    origin = request.headers.get("origin")
    # Заголовок браузера сохраняет исходный сайт при проксировании.
    if origin != "null" and request.headers.get("sec-fetch-site") == "same-origin":
        return token

    if origin == f"{request.url.scheme}://{request.url.netloc}" or origin in settings.cors_origins:
        return token
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Untrusted request origin")


async def get_user_access(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> UserAccess:
    access_token = credentials.credentials if credentials is not None else _get_cookie_token(request)
    if not access_token:
        raise _unauthenticated()
    key = settings.JWT_SECRET_KEY
    if not key or not settings.JWT_ISSUER or not settings.JWT_ACCESS_AUDIENCE:
        raise _auth_unavailable()

    try:
        payload = jwt.decode(
            access_token,
            key.get_secret_value(),
            algorithms=[settings.JWT_ALGORITHM],
            issuer=settings.JWT_ISSUER,
            audience=settings.JWT_ACCESS_AUDIENCE,
            options={f"require_{claim}": True for claim in _required_jwt_claims},
        )
        token = AccessTokenClaims.model_validate(payload)
        if not token.iat <= time.time() < token.exp:
            raise ValueError("Token is outside its validity period")
        subject = token.subject()
    except (JWTError, ValueError, TypeError, OverflowError) as error:
        raise _unauthenticated() from error

    try:
        access = await rpc.get_user_access(subject)
    except rpc.AuthRpcError as error:
        raise _auth_unavailable() from error

    if access is None:
        raise _unauthenticated()
    if access.disabled:
        raise _disabled()
    if access.authz_version < token.authz_version:
        raise _auth_unavailable()
    return access


async def get_current_user(access: Annotated[UserAccess, Depends(get_user_access)]) -> dict:
    try:
        profile = await rpc.get_user_profile(access.user_id)
    except rpc.AuthRpcError as error:
        raise _auth_unavailable() from error

    if profile is None:
        raise _unauthenticated()
    if profile.disabled:
        raise _disabled()
    return UserResponse(
        id=profile.user_id,
        username=profile.username,
        email=profile.email,
        full_name=profile.full_name,
        is_superuser=access.is_admin,
        fbs_stock_zero_approve=access.is_admin,
        permissions=[Fbs1Permissions.ADMIN] if access.is_admin else [],
    ).model_dump(mode="json")


async def get_current_admin(access: Annotated[UserAccess, Depends(get_user_access)]) -> dict:
    if not access.is_admin:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="The fbs1.admin permission is required",
        )
    return await get_current_user(access)
