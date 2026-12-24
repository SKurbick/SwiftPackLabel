from secrets import compare_digest

from fastapi import Depends, Request, Security
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials

from src.auth.dependencies import bearer_scheme, get_user_access
from src.settings import settings


assembly_tasks_api_key = APIKeyHeader(
    name="X-API-Key",
    scheme_name="AssemblyTasksApiKey",
    description="секретный ключ для поиска сз по rid",
    auto_error=False,
)


async def authorize_assembly_tasks(
    request: Request,
    api_key: str | None = Security(assembly_tasks_api_key),
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> None:
    """разрешает поиск по секрет кею"""
    expected_key = settings.ASSEMBLY_TASKS_API_KEY.get_secret_value()
    if expected_key and api_key and compare_digest(api_key.encode("utf-8"), expected_key.encode("utf-8")):
        return
    await get_user_access(request, credentials)
