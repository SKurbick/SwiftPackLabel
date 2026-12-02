import asyncio
from contextlib import AsyncExitStack

import redis.asyncio as redis

from starlette.middleware.cors import CORSMiddleware
from fastapi import FastAPI, status, Body
from src.settings import settings
from src.db import check_db_connected, check_db_disconnected
from src.routes import router
from src.auth.access_cache import UserAccessCache
from src.auth.access_events import subscribe_access_changes
from src.auth.rpc import AuthRpcClient
from src.cache import global_cache
from src.diagnostics import current_refresh_source, diagnostics_summary_logger, event_loop_lag_monitor
from src.internal.diagnostics_router import internal_diagnostics
from src.middleware import DuplicateRequestMiddleware, RequestIdMiddleware
from src.broker import broker_manager, RoutingKey, ExchangeName
from src.concurrency import shutdown_blocking_pool
from src.response import close_http_sessions
from src.background.database import connect_background_db, close_background_db
from src.background.jobs import periodic_jobs
from src.background.scheduler import BackgroundScheduler
from src.logger import app_logger as logger
# from src.supplies import onec_delivery_consumer

def include_router(application: FastAPI) -> None:
    application.include_router(router)
    application.include_router(internal_diagnostics)


def add_middleware(application: FastAPI, *args, **kwargs) -> None: # noqa
    application.add_middleware(
        *args,
        **kwargs
    )

def start_application() -> FastAPI:
    application = FastAPI(title='SwiftPackLabel', debug=settings.debug)
    include_router(application)

    # CORS middleware (внешний слой)
    add_middleware(
        application,
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=['*'],
        allow_headers=['*']
    )

    # Защита от дублирующих запросов (двойной клик)
    # Выполняется ПОСЛЕ CORS, использует Redis для блокировки
    application.add_middleware(DuplicateRequestMiddleware)
    application.add_middleware(RequestIdMiddleware)

    return application


app = start_application()

@app.on_event('startup')
async def startup() -> None:
    await check_db_connected()
    await global_cache.connect()
    await connect_background_db()
    app.state.background_scheduler = None
    if settings.BACKGROUND_JOBS_ENABLED:
        if settings.BACKGROUND_REDIS_DB == settings.REDIS_DB:
            raise ValueError("Для фоновых задач нужна отдельная БД Redis, чтобы очистка кеша не сбивала расписание")
        pool = redis.BlockingConnectionPool(
            host=settings.REDIS_HOST, port=settings.REDIS_PORT,
            password=settings.REDIS_PASSWORD or None, db=settings.BACKGROUND_REDIS_DB,
            max_connections=8, timeout=settings.REDIS_POOL_WAIT_SEC,
            socket_connect_timeout=5, socket_timeout=5,
        )
        scheduler = BackgroundScheduler(redis.Redis(connection_pool=pool), periodic_jobs(), close_redis=True)
        app.state.background_scheduler = scheduler
        scheduler.start()
    app.state.diagnostics_tasks = []
    if settings.DIAGNOSTICS_ENABLED:
        from src.db import db

        app.state.diagnostics_tasks.append(asyncio.create_task(event_loop_lag_monitor(settings)))
        app.state.diagnostics_tasks.append(asyncio.create_task(diagnostics_summary_logger(settings, db)))
    # Начальная инициализация кэша
    if settings.CACHE_WARMUP_ON_STARTUP:
        source_token = current_refresh_source.set("startup")
        try:
            await global_cache.request_refresh()
        finally:
            current_refresh_source.reset(source_token)
    else:
        logger.info("Стартовый прогрев кэша отключен через CACHE_WARMUP_ON_STARTUP=false")

    # Запуск автоматического фонового обновления кэша
    if settings.CACHE_BACKGROUND_REFRESH_ENABLED:
        await global_cache.start_background_refresh_all()
    else:
        logger.info("Фоновое обновление кэша отключено через CACHE_BACKGROUND_REFRESH_ENABLED=false")
    if settings.RABBITMQ_ENABLED:
        if settings.ONEC_CONSUMER_ENABLED:
            logger.info("Фоновая доставка отгрузок в 1C включена")
        else:
            logger.info("Фоновая доставка отгрузок в 1C отключена")
        async with AsyncExitStack() as brokers:
            broker = broker_manager.get_broker()
            brokers.push_async_callback(broker.stop)
            await broker.start()

            auth_broker = broker_manager.create_broker()
            brokers.push_async_callback(auth_broker.stop)
            access_cache = None
            if global_cache.redis_client is not None and settings.AUTH_ACCESS_CACHE_TTL_SEC:
                access_cache = UserAccessCache(global_cache.redis_client, settings.AUTH_ACCESS_CACHE_TTL_SEC)
                subscribe_access_changes(auth_broker, access_cache)
            await auth_broker.start()
            app.state.auth_access_cache = access_cache
            app.state.auth_access_rpc = AuthRpcClient(auth_broker)
            app.state.rabbit_resources = brokers.pop_all()
    else:
        logger.info("RabbitMQ broker отключен через RABBITMQ_ENABLED=false")


@app.on_event('shutdown')
async def shutdown() -> None:
    scheduler = getattr(app.state, "background_scheduler", None)
    if scheduler is not None:
        await scheduler.stop()
    for task in getattr(app.state, "diagnostics_tasks", []):
        if not task.done():
            task.cancel()
    if getattr(app.state, "diagnostics_tasks", []):
        await asyncio.gather(*app.state.diagnostics_tasks, return_exceptions=True)
    rabbit_resources = getattr(app.state, "rabbit_resources", None)
    if rabbit_resources is not None:
        app.state.auth_access_rpc = None
        app.state.auth_access_cache = None
        app.state.rabbit_resources = None
        await rabbit_resources.aclose()
    await global_cache.disconnect()
    await close_http_sessions()
    await close_background_db()
    await check_db_disconnected()
    shutdown_blocking_pool()


@app.get('/', status_code=status.HTTP_200_OK)
async def check_alive() -> dict:
    return {'status': 'alive'}
