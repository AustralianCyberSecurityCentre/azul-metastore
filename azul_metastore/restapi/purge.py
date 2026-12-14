"""Routes for purge data queries."""

import pendulum
from azul_bedrock import exceptions_metastore
from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException
from azul_bedrock.models_restapi import purge as bedr_purge
from fastapi import APIRouter, Depends, Path, Query, Response
from pendulum.parsing.exceptions import ParserError
from starlette.status import HTTP_400_BAD_REQUEST, HTTP_403_FORBIDDEN

from azul_metastore import context
from azul_metastore.query import purge as qpurge
from azul_metastore.restapi.quick import qr
from azul_metastore.restapi.status import ensure_writable

router = APIRouter()


def get_admin_ctx(ctx: context.Context = Depends(qr.ctx)) -> context.Context:
    """Dependency to require that a user is an admin before using an API endpoint."""
    if not ctx.is_admin():
        raise ApiException(
            status_code=HTTP_403_FORBIDDEN,
            internal=ExceptionCodeEnum.MetastoreUserNotAllowedToPurge,
            ref=f"user '{ctx.user_info}' not superuser",
            parameters={"username": ctx.user_info.username},
        )
    return ctx


@router.delete(
    "/v0/purge/submission/{track_source_references}",
    response_model=qr.gr(bedr_purge.PurgeSimulation | bedr_purge.PurgeResults),
    **qr.kw,
)
def purge_submission(
    resp: Response,
    track_source_references: str,
    timestamp: str = Query(description="Timestamp of submission to purge."),
    purge: bool = Query(False, description="Perform purge instead of simulation."),
    ctx: context.Context = Depends(get_admin_ctx),
):
    """Purge a set of submissions."""
    if purge:
        ensure_writable(ctx)
    try:
        pendulum.parse(timestamp)
    except ParserError:
        raise ApiException(
            status_code=HTTP_400_BAD_REQUEST,
            ref=f"The timestamp provided '{timestamp}' has an invalid format.",
            internal=ExceptionCodeEnum.MetastoreInvalidTimestampForPurge,
            parameters={"timestamp": timestamp},
        ) from None

    purger = qpurge.Purger()
    try:
        ret = purger.purge_submission(
            track_source_references=track_source_references,
            timestamp=timestamp,
            purge=purge,
        )
    except exceptions_metastore.InvalidPurgeException as e:
        raise exceptions_metastore.convert_exception_to_api_exception(
            base_exception=e,
            new_error_enum=ExceptionCodeEnum.MetastoreInvalidPurgeExceptionApi,
            status_code=HTTP_400_BAD_REQUEST,
        ) from None
    return qr.fr(ctx, ret or {}, resp)


@router.delete(
    "/v0/purge/link/{track_link}",
    response_model=qr.gr(bedr_purge.PurgeSimulation | bedr_purge.PurgeResults),
    **qr.kw,
)
def purge_link(
    resp: Response,
    track_link: str = Path(..., description="Tracking information of link to remove."),
    purge: bool = Query(False, description="Perform purge instead of simulation."),
    ctx: context.Context = Depends(get_admin_ctx),
):
    """Purge a manually added relationship between binaries."""
    if purge:
        ensure_writable(ctx)
    purger = qpurge.Purger()
    try:
        ret = purger.purge_link(
            track_link=track_link,
            purge=purge,
        )
    except exceptions_metastore.InvalidPurgeException as e:
        raise exceptions_metastore.convert_exception_to_api_exception(
            base_exception=e,
            new_error_enum=ExceptionCodeEnum.MetastoreInvalidPurgeExceptionApi,
            status_code=HTTP_400_BAD_REQUEST,
        ) from None
    return qr.fr(ctx, ret or {}, resp)
