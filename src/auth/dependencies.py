import time
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import jwt
from jose.exceptions import ExpiredSignatureError, JOSEError, JWTClaimsError
from pydantic import BaseModel, Field, StrictStr, TypeAdapter, ValidationError

from src.auth import rpc
from src.auth.rpc_models import UserAccess
from src.auth.schema import Fbs1Permissions, UserId, UserResponse
from src.diagnostics import diagnostics
from src.settings import settings


bearer_scheme = HTTPBearer(auto_error=False)
_user_id = TypeAdapter(UserId)
NumericDate = Annotated[float, Field(strict=True, allow_inf_nan=False)]
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})


class AccessTokenClaims(BaseModel):
    iss: StrictStr
    sub: StrictStr
    aud: StrictStr | list[StrictStr]
    jti: StrictStr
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


def _unauthenticated(reason: str, **fields: object) -> HTTPException:
    diagnostics.record_event(
        "AUTH_REJECTED", level="warning", message="Запрос авторизации отклонён", reason=reason, **fields,
    )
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


def _check_cookie_origin(request: Request) -> None:
    if request.method in _SAFE_METHODS:
        return

    origin = request.headers.get("origin")
    # Заголовок браузера сохраняет исходный сайт при проксировании.
    if origin != "null" and request.headers.get("sec-fetch-site") == "same-origin":
        return

    if origin == f"{request.url.scheme}://{request.url.netloc}" or origin in settings.cors_origins:
        return
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Untrusted request origin")


async def get_user_access(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> UserAccess:
    access_token = request.cookies.get(settings.AUTH_ACCESS_COOKIE_NAME)
    if access_token:
        _check_cookie_origin(request)
    elif credentials is not None:
        access_token = credentials.credentials
    else:
        raise _unauthenticated("missing_token")

    key = settings.JWT_SECRET_KEY
    audiences = (value.strip().rstrip("/") for value in settings.JWT_ACCESS_AUDIENCE.split(","))
    allowed_audiences = {audience for audience in audiences if audience}
    if not key or not settings.JWT_ISSUER or not allowed_audiences:
        raise _auth_unavailable()

    try:
        payload = jwt.decode(
            access_token,
            key.get_secret_value(),
            algorithms=[settings.JWT_ALGORITHM],
            options={"verify_iss": False, "verify_aud": False},
        )
        token = AccessTokenClaims.model_validate(payload)
    except ExpiredSignatureError as error:
        raise _unauthenticated("expired_token") from error
    except ValidationError as error:
        fields = sorted({str(item["loc"][0]) for item in error.errors(include_input=False) if item["loc"]})
        raise _unauthenticated("invalid_token_claims", fields=fields) from error
    except JWTClaimsError as error:
        raise _unauthenticated("invalid_token_claims") from error
    except (JOSEError, ValueError, TypeError, OverflowError) as error:
        raise _unauthenticated("invalid_jwt") from error

    if token.iss != settings.JWT_ISSUER:
        raise _unauthenticated("invalid_issuer")
    token_audiences = [token.aud] if isinstance(token.aud, str) else token.aud
    if allowed_audiences.isdisjoint(token_audiences):
        raise _unauthenticated("invalid_audience")
    now = time.time()
    if token.iat > now:
        raise _unauthenticated("token_not_yet_valid")
    if token.exp <= now:
        raise _unauthenticated("expired_token")
    try:
        subject = token.subject()
    except ValueError as error:
        raise _unauthenticated("invalid_subject") from error

    try:
        access = await rpc.get_user_access(subject)
    except rpc.AuthRpcError as error:
        raise _auth_unavailable() from error

    if access is None:
        raise _unauthenticated("user_access_not_found")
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
        raise _unauthenticated("user_profile_not_found")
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
