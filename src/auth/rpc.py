import asyncio
from enum import StrEnum
from uuid import UUID, uuid4

from aio_pika.exceptions import AMQPException, ChannelInvalidStateError
from faststream.exceptions import FastStreamException
from faststream.rabbit import RabbitBroker

from src.auth.rpc_models import RpcResponse, UserAccess, UserIdentity, UserProfile
from src.auth.schema import DOMAIN_NAME
from src.logger import app_logger as logger
from src.settings import settings


class _Queue(StrEnum):
    USERS = "auth.users.get"
    USERS_ACCESS = "auth.users.access.get"


class AuthRpcError(Exception):
    """Сервис авторизации не вернул корректный ответ."""


class AuthRpcClient:
    def __init__(self, broker: RabbitBroker) -> None:
        self._broker = broker
        self._timeout = settings.RPC_TIMEOUT

    async def get_user_access(self, subject: int | UUID) -> UserAccess | None:
        return await self._get_user(_Queue.USERS_ACCESS, UserAccess, subject, domain=DOMAIN_NAME)

    async def get_user_profile(self, user_id: int) -> UserProfile | None:
        return await self._get_user(_Queue.USERS, UserProfile, user_id, with_disabled=True)

    async def _get_user[User: UserIdentity](
        self,
        queue: _Queue,
        model: type[User],
        subject: int | UUID,
        **filters: str | bool,
    ) -> User | None:
        id_filter = (
            {"external_ids": [str(subject)]} if isinstance(subject, UUID) else {"user_ids": [subject]}
        )
        request_id = str(uuid4())
        try:
            async with asyncio.timeout(self._timeout):
                response = await self._broker.request(
                    message={"data": {**id_filter, **filters, "limit": 1, "offset": 0, "updated_at": None}},
                    queue=queue.value,
                    correlation_id=request_id,
                    headers={
                        "event": f"{queue.value.removeprefix('auth.')}.request",
                        "event_id": request_id,
                        "service_name": DOMAIN_NAME,
                    },
                    timeout=self._timeout,
                )
            result = RpcResponse[model].model_validate_json(response.body)
            if result.data is None:
                raise ValueError("Auth RPC returned an error")
            users = result.data.users
            if not users:
                return None
            if len(users) != 1 or not users[0].matches(subject):
                raise ValueError("Unexpected user in RPC response")
            return users[0]
        except (
            AMQPException, ChannelInvalidStateError, FastStreamException, OSError, TimeoutError, ValueError,
        ) as error:
            logger.warning("RPC авторизации {} завершился ошибкой {}", queue, type(error).__name__)
            raise AuthRpcError() from error
