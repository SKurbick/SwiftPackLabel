from typing import Any

import jwt

from src.settings import settings


_MODERN_CLAIMS = frozenset({
    "auth_schema_version", "authz_version", "token_type", "iss", "aud", "sub", "sid", "auth_time",
})


def decode_access_token(token: str, audiences: list[str]) -> dict[str, Any]:
    key = settings.JWT_SECRET_KEY.get_secret_value()
    algorithms = [settings.JWT_ALGORITHM]
    try:
        payload = jwt.decode(
            token,
            key,
            algorithms=algorithms,
            audience=audiences,
            issuer=settings.JWT_ISSUER,
            options={"require": ["exp", "token_type"]},
        )
    except jwt.MissingRequiredClaimError as error:
        if error.claim != "token_type":
            raise
        # Старый Auth выдавал подписанный токен с user_id и флагом viewing.
        payload = jwt.decode(
            token,
            key,
            algorithms=algorithms,
            options={"require": ["exp", "user_id", "viewing"]},
        )
        if _MODERN_CLAIMS.intersection(payload) or type(payload["viewing"]) is not bool:
            raise jwt.InvalidTokenError("Invalid legacy access token") from error
        payload["authz_version"] = 0
    else:
        if payload["token_type"] != "access":
            raise jwt.InvalidTokenError("Access token required")

    if "sub" not in payload and "user_id" in payload:
        payload["sub"] = str(payload["user_id"])
    return payload
