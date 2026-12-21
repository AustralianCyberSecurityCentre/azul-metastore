"""System status and REST API mutation protection."""

from threading import RLock

import cachetools
from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException, DispatcherApiException
from azul_bedrock.models_restapi.dispatcher import DispatcherStatusResponse
from fastapi import APIRouter, Response
from starlette.status import HTTP_423_LOCKED, HTTP_503_SERVICE_UNAVAILABLE

from azul_metastore import context
from azul_metastore.common import memcache
from azul_metastore.restapi.quick import _get_base
from azul_metastore.settings import get as get_metastore_settings

router = APIRouter()


class SystemStatusResponse(DispatcherStatusResponse):
    """Dispatcher status and the effective REST API read-only state."""

    read_only: bool


def is_readonly(status: DispatcherStatusResponse) -> bool:
    """Determine whether user mutations are disabled."""
    return get_metastore_settings().readonly_mode or any(event.type == "plugins_paused" for event in status.statuses)


def _status_unavailable(error: DispatcherApiException) -> ApiException:
    """Return a service error rather than assuming that mutations are safe."""
    return ApiException(
        status_code=HTTP_503_SERVICE_UNAVAILABLE,
        internal=ExceptionCodeEnum(error.detail["internal"]),
        ref="Unable to determine dispatcher status",
        external_override="Unable to determine system status. State-changing operations are temporarily unavailable.",
    )


def _get_dispatcher_status(ctx: context.BaseContext) -> DispatcherStatusResponse:
    """Read the current dispatcher status without caching it."""
    try:
        return ctx.dispatcher.get_status()
    except DispatcherApiException as e:
        raise _status_unavailable(e) from e


@cachetools.cached(
    cache=memcache.get_ttl_cache("dispatcher-status", maxsize=1, ttl=5),
    key=lambda _ctx: (),
    lock=RLock(),
)
def _get_cached_dispatcher_status(
    ctx: context.BaseContext,
) -> DispatcherStatusResponse:
    """Return dispatcher status cached for five seconds."""
    return _get_dispatcher_status(ctx)


def _raise_if_readonly(readonly: bool) -> None:
    """Reject mutations when read-only mode is active."""
    if readonly:
        raise ApiException(
            status_code=HTTP_423_LOCKED,
            internal=ExceptionCodeEnum.MetastoreReadOnlyMode,
            external_override="Azul is currently in read-only mode. State-changing operations are disabled.",
        )


def ensure_writable(ctx: context.BaseContext) -> None:
    """Prevent synchronous REST API mutations while the system is read-only."""
    _raise_if_readonly(get_metastore_settings().readonly_mode)
    _raise_if_readonly(is_readonly(_get_dispatcher_status(ctx)))


async def async_ensure_writable(ctx: context.BaseContext) -> None:
    """Prevent asynchronous REST API mutations while the system is read-only."""
    _raise_if_readonly(get_metastore_settings().readonly_mode)
    try:
        status = await ctx.dispatcher.async_get_status()
    except DispatcherApiException as e:
        raise _status_unavailable(e) from e
    _raise_if_readonly(is_readonly(status))


def get_effective_readonly() -> bool:
    """Return the effective read-only state without requiring an OpenSearch query."""
    if get_metastore_settings().readonly_mode:
        return True
    return is_readonly(_get_dispatcher_status(_get_base()))


@router.get("/v0/status")
def get_system_status(resp: Response) -> SystemStatusResponse:
    """Return operational status events and whether user mutations are disabled."""
    resp.headers["Cache-Control"] = "no-store"
    status = _get_cached_dispatcher_status(_get_base())
    return SystemStatusResponse(statuses=status.statuses, read_only=is_readonly(status))
