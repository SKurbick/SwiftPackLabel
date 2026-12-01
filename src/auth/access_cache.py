import asyncio

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import WatchError

from src.auth.rpc_models import UserAccess
from src.auth.schema import DOMAIN_NAME


class UserAccessCache:
    _timeout = 0.5

    def __init__(self, redis: Redis, ttl_seconds: int) -> None:
        self._redis = redis
        self.ttl_seconds = ttl_seconds

    @staticmethod
    def _key(user_id: int) -> str:
        return f"swiftpacklabel:auth:access:{DOMAIN_NAME}:{user_id}"

    @staticmethod
    def _parse(raw: bytes | str | None, user_id: int) -> UserAccess | None:
        if raw is None:
            return None
        try:
            snapshot = UserAccess.model_validate_json(raw)
        except ValidationError:
            return None
        return snapshot if snapshot.user_id == user_id else None

    async def get(self, user_id: int) -> UserAccess | None:
        async with asyncio.timeout(self._timeout):
            raw = await self._redis.get(self._key(user_id))
        return self._parse(raw, user_id)

    async def save_if_newer(self, snapshot: UserAccess, ttl_seconds: int | None = None) -> UserAccess:
        key = self._key(snapshot.user_id)
        ttl = self.ttl_seconds if ttl_seconds is None else min(self.ttl_seconds, ttl_seconds)
        async with asyncio.timeout(self._timeout):
            while True:
                async with self._redis.pipeline() as pipe:
                    try:
                        await pipe.watch(key)
                        current = self._parse(await pipe.get(key), snapshot.user_id)
                        if current is not None and current.authz_version >= snapshot.authz_version:
                            return current
                        pipe.multi()
                        pipe.set(key, snapshot.model_dump_json(), ex=ttl)
                        await pipe.execute()
                        return snapshot
                    except WatchError:
                        continue
