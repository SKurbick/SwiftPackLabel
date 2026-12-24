from typing import Annotated

from fastapi import APIRouter, Depends

from src.auth.dependencies import get_current_user
from src.auth.schema import UserResponse


auth = APIRouter(prefix="/auth", tags=["Auth"])


@auth.get("/me", response_model=UserResponse)
async def get_current_user_info(user: Annotated[dict, Depends(get_current_user)]) -> dict:
    return user
