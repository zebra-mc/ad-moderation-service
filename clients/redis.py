from redis.asyncio import Redis

from settings import REDIS_TIMEOUT_S


def create_client(url: str) -> Redis:
    return Redis.from_url(
        url, decode_responses=True,
        socket_connect_timeout=REDIS_TIMEOUT_S, socket_timeout=REDIS_TIMEOUT_S,
    )
