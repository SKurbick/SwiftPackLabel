from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, Field


DOMAIN_NAME = "fbs1"
UserId = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]


class Fbs1Permissions(StrEnum):
    ADMIN = f"{DOMAIN_NAME}.admin"


class UserResponse(BaseModel):
    id: UserId
    username: str
    email: str
    full_name: str | None
    is_superuser: bool
    fbs_stock_zero_approve: bool
    permissions: list[Fbs1Permissions]
