import time
from typing import Annotated

import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import ValidationError
from redis.exceptions import RedisError

from src.auth.access_cache import UserAccessCache
from src.auth.jwt_service import decode_access_token
from src.auth.rpc import AuthRpcClient, AuthRpcError
from src.auth.rpc_models import UserAccess
from src.auth.schema import Fbs1Permissions, UserResponse
from src.auth.token_models import AccessTokenPayload
from src.diagnostics import diagnostics
from src.settings import settings


bearer_scheme = HTTPBearer(scheme_name="BearerAuth", bearerFormat="JWT", auto_error=False)
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})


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


def _get_access_token(request: Request, credentials: HTTPAuthorizationCredentials | None) -> AccessTokenPayload:
    access_token = request.cookies.get(settings.AUTH_ACCESS_COOKIE_NAME)
    if access_token:
        _check_cookie_origin(request)
    elif credentials is not None and credentials.credentials:
        access_token = credentials.credentials
    else:
        raise _unauthenticated("missing_token")

    audiences = (value.strip().rstrip("/") for value in settings.JWT_ACCESS_AUDIENCE.split(","))
    allowed_audiences = [audience for audience in audiences if audience]
    if not settings.JWT_SECRET_KEY or not settings.JWT_ISSUER or not allowed_audiences:
        raise _auth_unavailable()

    try:
        return AccessTokenPayload.model_validate(decode_access_token(access_token, allowed_audiences))
    except jwt.ExpiredSignatureError as error:
        raise _unauthenticated("expired_token") from error
    except jwt.InvalidIssuerError as error:
        raise _unauthenticated("invalid_issuer") from error
    except jwt.InvalidAudienceError as error:
        raise _unauthenticated("invalid_audience") from error
    except jwt.ImmatureSignatureError as error:
        raise _unauthenticated("token_not_yet_valid") from error
    except jwt.MissingRequiredClaimError as error:
        raise _unauthenticated("invalid_token_claims", fields=[error.claim]) from error
    except ValidationError as error:
        fields = sorted({str(item["loc"][0]) for item in error.errors(include_input=False) if item["loc"]})
        raise _unauthenticated("invalid_token_claims", fields=fields) from error
    except (jwt.PyJWTError, ValueError, TypeError, OverflowError) as error:
        raise _unauthenticated("invalid_jwt") from error


def _get_auth_rpc(request: Request) -> AuthRpcClient:
    client = getattr(request.app.state, "auth_access_rpc", None)
    if client is None:
        raise _auth_unavailable()
    return client


async def get_user_access(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> UserAccess:
    token = _get_access_token(request, credentials)
    if token.exp <= time.time():
        raise _unauthenticated("expired_token")
    client = _get_auth_rpc(request)
    subject = token.subject
    # События обновления прав адресуются по внутреннему user_id.
    cache: UserAccessCache | None = (
        getattr(request.app.state, "auth_access_cache", None) if isinstance(subject, int) else None
    )
    access = None
    if cache is not None:
        try:
            access = await cache.get(subject)
        except (RedisError, TimeoutError):
            pass

    if access is None or access.authz_version < token.authz_version:
        try:
            access = await client.get_user_access(subject)
        except AuthRpcError as error:
            raise _auth_unavailable() from error
        if access is not None and access.authz_version >= token.authz_version and cache is not None:
            try:
                access = await cache.save_if_newer(access)
            except (RedisError, TimeoutError):
                pass

    if token.exp <= time.time():
        raise _unauthenticated("expired_token")
    if access is None:
        raise _unauthenticated("user_access_not_found")
    if access.authz_version < token.authz_version:
        raise _auth_unavailable()
    if access.disabled:
        raise _disabled()
    return access


async def get_current_user(
    access: Annotated[UserAccess, Depends(get_user_access)],
    client: Annotated[AuthRpcClient, Depends(_get_auth_rpc)],
) -> dict:
    try:
        profile = await client.get_user_profile(access.user_id)
    except AuthRpcError as error:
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


async def get_current_admin(
    access: Annotated[UserAccess, Depends(get_user_access)],
    client: Annotated[AuthRpcClient, Depends(_get_auth_rpc)],
) -> dict:
    if not access.is_admin:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="The fbs1.admin permission is required",
        )
    return await get_current_user(access, client)
