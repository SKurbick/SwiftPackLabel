from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, Field, StrictBool, model_validator

from src.auth.schema import DOMAIN_NAME, Fbs1Permissions, UserId


class UserIdentity(BaseModel):
    user_id: UserId
    external_id: UUID | None = None
    disabled: StrictBool
    updated_at: datetime

    def matches(self, subject: int | UUID) -> bool:
        if isinstance(subject, UUID):
            return self.external_id == subject
        return self.user_id == subject


class UserAccess(UserIdentity):
    authz_version: Annotated[int, Field(strict=True, ge=0)]
    permissions: list[Annotated[str, Field(strict=True, pattern=rf"^{DOMAIN_NAME}\..+")]]

    @property
    def is_admin(self) -> bool:
        return Fbs1Permissions.ADMIN in self.permissions


class UserProfile(UserIdentity):
    username: str
    email: str
    full_name: str | None


class _RpcErrorResponse(BaseModel):
    code: str
    message: str


class _UsersPage[User: UserIdentity](BaseModel):
    users: list[User]


class RpcResponse[User: UserIdentity](BaseModel):
    data: _UsersPage[User] | None = None
    error: _RpcErrorResponse | None = None

    @model_validator(mode="after")
    def validate_result(self) -> Self:
        if (self.data is None) == (self.error is None):
            raise ValueError("RPC response must contain either data or error")
        return self


class UserAccessChangedPayload(BaseModel):
    schema_version: Literal[1]
    data: _UsersPage[UserAccess]
