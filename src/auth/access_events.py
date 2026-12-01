from datetime import UTC, datetime
from math import ceil

from faststream.middlewares import AckPolicy
from faststream.rabbit import ExchangeType, QueueType, RabbitBroker, RabbitExchange, RabbitMessage, RabbitQueue

from src.auth.access_cache import UserAccessCache
from src.auth.rpc_models import UserAccessChangedPayload
from src.auth.schema import DOMAIN_NAME
from src.logger import app_logger as logger


def subscribe_access_changes(broker: RabbitBroker, cache: UserAccessCache) -> None:
    @broker.subscriber(
        queue=RabbitQueue(
            f"{DOMAIN_NAME}.users.access.changed",
            routing_key=f"user.access.changed.{DOMAIN_NAME}",
            durable=True,
            queue_type=QueueType.QUORUM,
        ),
        exchange=RabbitExchange(
            "auth.users.access.events", type=ExchangeType.DIRECT, durable=True, declare=False,
        ),
        ack_policy=AckPolicy.NACK_ON_ERROR,
        no_reply=True,
    )
    async def update_user_access(body: UserAccessChangedPayload, message: RabbitMessage) -> None:
        headers = message.headers
        if headers.get("event") != "user.access.changed" or headers.get("domain") != DOMAIN_NAME:
            logger.warning("Неверный тип или домен события обновления прав {}", DOMAIN_NAME)
            return
        try:
            published_at = datetime.fromisoformat(headers["timestamp"])
            age = ceil((datetime.now(UTC) - published_at).total_seconds())
        except (KeyError, TypeError, ValueError):
            logger.warning("Некорректное время события обновления прав {}", DOMAIN_NAME)
            return
        ttl = cache.ttl_seconds - max(0, age)
        if ttl <= 0:
            return
        for snapshot in body.data.users:
            await cache.save_if_newer(snapshot, ttl_seconds=ttl)
