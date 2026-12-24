from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, Field, StrictStr, TypeAdapter, model_validator

from src.auth.schema import UserId


_user_id = TypeAdapter(UserId)


class AccessTokenPayload(BaseModel):
    sub: StrictStr
    user_id: UserId | None = None
    auth_schema_version: Literal[2, 3] = 2
    exp: Annotated[float, Field(strict=True, allow_inf_nan=False)]
    authz_version: Annotated[int, Field(strict=True, ge=0)]

    @property
    def subject(self) -> int | UUID:
        if self.auth_schema_version == 3:
            return UUID(self.sub)
        if not self.sub.isascii() or not self.sub.isdecimal():
            raise ValueError("Invalid token subject")
        return _user_id.validate_python(int(self.sub))

    @model_validator(mode="after")
    def validate_subject(self) -> Self:
        subject = self.subject
        if isinstance(subject, int) and self.user_id is not None and self.user_id != subject:
            raise ValueError("Inconsistent user ID")
        return self
