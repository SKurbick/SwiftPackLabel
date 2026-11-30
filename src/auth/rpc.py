import asyncio
import json
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from aio_pika import Message
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustChannel, AbstractRobustConnection
from aio_pika.exceptions import AMQPException, ChannelInvalidStateError

from src.auth.rpc_models import RpcResponse, UserAccess, UserIdentity, UserProfile
from src.auth.schema import DOMAIN_NAME
from src.logger import app_logger as logger
from src.settings import settings


class _Queue(StrEnum):
    USERS = "auth.users.get"
    USERS_ACCESS = "auth.users.access.get"


class AuthRpcError(Exception):
    """Сервис авторизации не вернул корректный ответ."""


class RpcTransport:
    def __init__(self) -> None:
        self._channel: AbstractRobustChannel | None = None
        self._reply_queue = ""
        self._pending: dict[str, asyncio.Future[bytes]] = {}

    async def start(self, connection: AbstractRobustConnection) -> None:
        channel = await connection.channel(on_return_raises=True)
        try:
            queue = await channel.declare_queue(
                f"{DOMAIN_NAME}.auth.rpc.reply.{uuid4()}",
                durable=True,
                arguments={"x-expires": 180_000, "x-message-ttl": 180_000},
            )
            await queue.consume(self._receive, no_ack=True)
        except BaseException:
            await channel.close()
            raise
        self._reply_queue = queue.name
        self._channel = channel

    async def close(self) -> None:
        channel = self._channel
        self._channel = None
        if channel is not None:
            await channel.close()

    async def _receive(self, message: AbstractIncomingMessage) -> None:
        pending = self._pending.get(message.correlation_id or "")
        if pending is not None and not pending.done():
            pending.set_result(message.body)

    async def request(
        self,
        *,
        message: dict[str, Any],
        queue: str,
        headers: dict[str, str],
        correlation_id: str,
        timeout: float,
    ) -> bytes:
        channel = self._channel
        if channel is None:
            raise AuthRpcError()

        response = asyncio.get_running_loop().create_future()
        self._pending[correlation_id] = response
        try:
            async with asyncio.timeout(timeout):
                await channel.default_exchange.publish(
                    Message(
                        json.dumps(message).encode(),
                        content_type="application/json",
                        correlation_id=correlation_id,
                        headers=headers,
                        reply_to=self._reply_queue,
                        expiration=timeout,
                    ),
                    routing_key=queue,
                )
                return await response
        finally:
            self._pending.pop(correlation_id, None)


transport = RpcTransport()


async def get_user_access(subject: int | UUID) -> UserAccess | None:
    access = await _get_user(_Queue.USERS_ACCESS, UserAccess, subject, domain=DOMAIN_NAME)
    if access is not None and any(
        not permission.startswith(f"{DOMAIN_NAME}.") or permission == f"{DOMAIN_NAME}."
        for permission in access.permissions
    ):
        raise AuthRpcError()
    return access


async def get_user_profile(user_id: int) -> UserProfile | None:
    return await _get_user(_Queue.USERS, UserProfile, user_id, with_disabled=True)


async def _get_user[User: UserIdentity](
    queue: _Queue,
    model: type[User],
    subject: int | UUID,
    **filters: str | bool,
) -> User | None:
    if not settings.RABBITMQ_ENABLED:
        raise AuthRpcError()

    id_filter = (
        {"external_ids": [str(subject)]} if isinstance(subject, UUID) else {"user_ids": [subject]}
    )
    request_id = str(uuid4())
    try:
        response = await transport.request(
            message={"data": {**id_filter, **filters, "limit": 1}},
            queue=queue.value,
            headers={
                "event": f"{queue.value.removeprefix('auth.')}.request",
                "event_id": request_id,
                "service_name": DOMAIN_NAME,
            },
            correlation_id=request_id,
            timeout=settings.RPC_TIMEOUT,
        )
        result = RpcResponse[model].model_validate_json(response)
    except (AMQPException, ChannelInvalidStateError, OSError, ValueError) as error:
        logger.warning("RPC авторизации {} завершился ошибкой {}", queue, type(error).__name__)
        raise AuthRpcError() from error

    if result.data is None:
        raise AuthRpcError()

    users = result.data.users
    if not users:
        return None
    if len(users) != 1 or not users[0].matches(subject):
        raise AuthRpcError()
    return users[0]
