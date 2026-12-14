"""Submit new binaries to Azul dispatcher."""

import asyncio
import logging
import os
from collections.abc import Callable
from typing import AsyncIterable

import pendulum
from azul_bedrock import exceptions_metastore
from azul_bedrock import models_network as azm
from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException, BaseAzulException
from azul_bedrock.exceptions_security import SecurityAccessException, SecurityParseException
from azul_bedrock.models_network import DataLabel, SourceSettingsKeys
from azul_bedrock.models_restapi import binaries_data as bedr_bdata
from azul_bedrock.models_restapi import binaries_download as bedr_binaries_down
from fastapi import UploadFile
from starlette.status import (
    HTTP_400_BAD_REQUEST,
    HTTP_404_NOT_FOUND,
    HTTP_422_UNPROCESSABLE_CONTENT,
    HTTP_500_INTERNAL_SERVER_ERROR,
)

from azul_metastore import context, settings
from azul_metastore.common import data_common, fileformat
from azul_metastore.models import basic_events
from azul_metastore.query import binary_create
from azul_metastore.query.binary2 import (
    binary_read,
    binary_submit_dataless,
    binary_submit_manual,
)
from azul_metastore.query.status import create_download_status

logger = logging.getLogger(__name__)

# Max time to wait for a binary submission to dispatcher (10minutes to allow very large file upload 4GiB etc)
SUBMIT_BINARY_TIMEOUT_SECONDS = 600


def _transform_metadata_to_binary_entity(
    bin_info: azm.Datastream, filename: str | None, augstreams: list[azm.Datastream]
) -> azm.BinaryEvent.Entity:
    """Transform metadata into an entity."""
    ret = bin_info.to_input_entity()
    if filename:
        ret.features.append(azm.FeatureValue(name="filename", type=azm.FeatureType.Filepath, value=filename))
        # Add the extension as a feature if the filename has one.
        extension = os.path.splitext(filename)[1]
        extension = extension.replace(".", "", 1)
        if extension:
            ret.features.append(
                azm.FeatureValue(name="submission_file_extension", type=azm.FeatureType.String, value=extension)
            )
    ret.datastreams += augstreams
    return ret


async def _submit_binary_data_with_sources(
    ctx: context.Context, sources: list[str], label: azm.DataLabel, data: UploadFile | AsyncIterable[bytes]
) -> azm.Datastream:
    """Submit binary data to multiple sources and return the file info."""
    # If there are multiple sources, copy from one source to another after initial submission
    if len(sources) == 0:
        raise BaseAzulException(internal=ExceptionCodeEnum.MetastoreNoSourcesForBinarySubmission)

    initial_source = sources[0]
    meta = await ctx.dispatcher.async_submit_binary(initial_source, label, data, SUBMIT_BINARY_TIMEOUT_SECONDS)

    if meta.sha256:
        for additional_source in sources[1:]:
            ctx.dispatcher.copy_binary(initial_source, additional_source, label, meta.sha256)
    else:
        logger.warning("Failed to copy datastream due to sha256 not being set!")

    return meta


async def _process_augmented_streams(
    ctx: context.Context, sources_to_submit: list[str], augstreams: list[tuple[DataLabel, UploadFile]] | None
) -> list[azm.Datastream]:
    """Process all the aug streams as a single async task."""
    aug_tasks: dict[str, asyncio.Task[azm.Datastream]] = {}
    # process all the aug streams.
    async with asyncio.TaskGroup() as tg:
        for label, aug_binary in augstreams or []:
            if label == "content":
                raise ApiException(
                    status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                    ref="augmented stream cannot be 'content'",
                    internal=ExceptionCodeEnum.MetastoreBadAugmentedStreamLabel,
                )

            augTask = tg.create_task(
                _submit_binary_data_with_sources(ctx, sources_to_submit, azm.DataLabel(label), aug_binary)
            )
            aug_tasks[label] = augTask

    # Now all the aug
    augstream_meta = []
    for label, completed_task in aug_tasks.items():
        aug_meta = completed_task.result()
        aug_meta.label = azm.DataLabel(label)
        augstream_meta.append(aug_meta)

    return augstream_meta


def _submit_binary_event(
    *,
    author: azm.Author,
    entity: azm.BinaryEvent.Entity,
    filename: str | None,
    source: str,
    timestamp: str,
    references: dict[str, str],
    submit_settings: dict[str, str],
    security: str,
    ctx: context.Context,
    priv_ctx: context.Context,
    expedite: bool,
    before_publish: Callable[[], None] | None = None,
):
    """Submit an event to the dispatcher."""
    # check that source is valid
    if not settings.check_source_exists(source):
        raise ApiException(
            status_code=HTTP_400_BAD_REQUEST,
            internal=ExceptionCodeEnum.MetastoreInvalidSourceForBinarySubmission,
            parameters={"source": source},
        )
    try:
        settings.check_source_references(source, references)
    except exceptions_metastore.BadSourceRefsException as e:
        raise ApiException(
            status_code=HTTP_400_BAD_REQUEST,
            internal=ExceptionCodeEnum.MetastoreBadSourceReferenceDefinition,
            parameters={"inner_exception": str(e)},
        ) from None

    author.security = security

    # Remove on any event beyond the inital submission as, always 1 on a sourced event.
    if submit_settings:
        submit_settings[SourceSettingsKeys.SETTINGS_DEPTH_REMOVAL_KEY.value] = "2"
    event_details = azm.BinaryEvent(
        kafka_key="meta-tmp",  # temporary id so we can create the object
        action=azm.BinaryAction.Sourced,
        model_version=azm.CURRENT_MODEL_VERSION,
        timestamp=timestamp,  # type: ignore
        author=author,
        entity=entity,
        source=azm.Source(
            name=source,
            timestamp=timestamp,  # type: ignore
            references=references,
            settings=submit_settings,
            path=[
                azm.PathNode(
                    author=author,
                    action=azm.BinaryAction.Sourced,
                    timestamp=timestamp,  # type: ignore
                    sha256=entity.sha256 or "",
                    filename=data_common.basename(filename) if filename else None,
                    size=entity.size,
                    file_format=entity.file_format,
                )
            ],
            security=security,
        ),
    )
    # set fake ID as dispatcher will generate a proper one
    event_details.kafka_key = "tmp"
    submission = [event_details]
    if expedite:
        # generate deep copy with the expedite flag set
        ev_expedited = azm.BinaryEvent(**event_details.model_dump())
        ev_expedited.flags.expedite = True
        # Explicitly re-assign the child object or pydantic will exclude it during json dump as it's considered unset.
        ev_expedited.flags = ev_expedited.flags
        submission.append(ev_expedited)

    # Recheck the pause state immediately before publishing user events.
    if before_publish is not None:
        before_publish()
    # send to dispatcher and get enhanced copy of events
    resp = ctx.dispatcher.submit_events(submission, model=azm.ModelType.Binary, include_ok=True)

    # index to metastore immediately
    # slow - skip this for automated submissions
    if expedite:
        try:
            # write events immediately
            binary_create.create_binary_events(
                priv_ctx,
                [azm.BinaryEvent(**x) for x in resp.ok],
                immediate=True,
            )
        except Exception as e:
            raise ApiException(
                status_code=HTTP_500_INTERNAL_SERVER_ERROR,
                ref="Unable to submit binary event to metastore immediately",
                internal=ExceptionCodeEnum.MetastoreUnableToSubmitBinaryEventImmediately,
                parameters={"inner_exception": str(e)},
            ) from e

    if len(resp.ok) == 0:
        raise ApiException(
            status_code=HTTP_500_INTERNAL_SERVER_ERROR,
            ref="Dispatcher rejected the submitted events",
            internal=ExceptionCodeEnum.MetastoreBinarySubmitDispatcherRejectedEvent,
            parameters={"response": str(resp)},
        )
    model = basic_events.BinaryEvent(**resp.ok[0])
    return model


async def high_level_submit_binary(
    ctx: context.Context,
    priv_ctx: context.Context,
    *,
    binary: UploadFile | None = None,
    sha256: str = "",
    source: str | None = "",
    references: dict | None = None,
    parent_sha256: str = "",
    relationship: dict | None = None,
    submit_settings: dict | None = None,
    filename: str | None = "",
    timestamp: str = "",
    security: str = "",
    extract: bool = False,
    password: str = "",
    user: str = "",
    augstreams: list[tuple[DataLabel, UploadFile]] | None = None,
    expedite: bool = False,
    before_publish: Callable[[], None] | None = None,
) -> list[bedr_bdata.BinaryData]:
    """Submit a binary to Azul."""
    if references is None:
        references = dict()
    if relationship is None:
        relationship = dict()
    if submit_settings is None:
        submit_settings = dict()

    try:
        ctx.azsec.check_access(ctx.get_user_access().security.labels, security, raise_error=True)
    except SecurityParseException:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionBadSecurityString,
            ref="Must provide valid security string.",
        ) from None
    except SecurityAccessException as e:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="security greater than user permissions",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionUserSecurity,
            parameters={"inner_exception": str(e)},
        ) from e

    if not parent_sha256 and not source:
        raise ApiException(
            status_code=HTTP_400_BAD_REQUEST,
            ref="Must provide source or parent information.",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionSourceOrParent,
        )

    if parent_sha256 and source:
        raise ApiException(
            status_code=400,
            ref="cannot insert binary to source and parent at same time",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionParentAndSource,
        )

    if not binary and not sha256:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="Must supply binary or sha256",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionNoSha256Provided,
        )

    # Not checking that parent stream exists as the only check that matters is that the stream was present in Azul.
    if (
        parent_sha256
        and not binary_read.verify_stream_exists(ctx, parent_sha256, is_check_stream_in_dispatcher=False)[0]
    ):
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="Parent Id (sha256) must already exist",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionParentNotFound,
        )

    is_source_submission = bool(source)
    author = azm.Author(category="user", name=user)

    sources_to_submit = []
    if is_source_submission:
        sources_to_submit.append(source)
    else:
        # attaching to parent, query opensearch to get list of sources
        sources_to_submit = binary_read.list_all_sources_for_binary(ctx, parent_sha256)

    augstream_meta = await _process_augmented_streams(ctx, sources_to_submit, augstreams)

    entities: list[azm.BinaryEvent.Entity] = []
    if binary:
        try:
            async for data, fname in fileformat.unpack_content(binary, extract, password):
                # archives always need to use internal filename
                # non-archives always need to use provided filename
                local_filename = fname if extract else filename
                # submit file to dispatcher and transform returned metadata
                binary_details = await _submit_binary_data_with_sources(
                    ctx, sources_to_submit, azm.DataLabel.CONTENT, data
                )
                # the dispatcher sets the label - override it here
                # FUTURE make dispatcher set this label
                binary_details.label = azm.DataLabel.CONTENT
                entity = _transform_metadata_to_binary_entity(
                    binary_details, local_filename, augstreams=augstream_meta
                )
                entities.append(entity)
        except exceptions_metastore.ExtractException as e:
            raise ApiException(
                status_code=HTTP_422_UNPROCESSABLE_CONTENT,
                ref="bad_bundled_submission",
                internal=ExceptionCodeEnum.MetastoreUnableToExtractProvidedArchive,
                parameters={"inner_exception": str(e)},
            ) from None
    else:
        # dataless submission
        # this query limits docs to the callers permissions
        # so the hash may exist in the system but the error is raised anyway
        try:
            doc = next(binary_submit_dataless.stream_dispatcher_events_for_binary(ctx, sha256))
        except StopIteration:
            raise ApiException(
                status_code=HTTP_404_NOT_FOUND,
                ref="Unable to find existing metadata",
                internal=ExceptionCodeEnum.MetastoreDatalessSubmissionBinaryDoesNotExist,
                parameters={"sha256": sha256},
            ) from None
        # first entry in data block must have been generated by dispatcher for 'content'
        binary_details = azm.BinaryEvent(**doc).entity.datastreams[0]
        entity = _transform_metadata_to_binary_entity(binary_details, filename, augstreams=augstream_meta)
        entities.append(entity)
    if not entities:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="Unable to extract files",
            internal=ExceptionCodeEnum.MetastoreUnableToExtractAnyFiles,
        )

    # Submit events to dispatcher and track the returned submission data.
    return_val: list[bedr_bdata.BinaryData] = []

    for entity in entities:
        # Indexing first element because that is where we store the main content with the label "content".
        # This is the main binary that has been uploaded for the event in question and is the metadata we want.
        new_model = bedr_bdata.BinaryData(**entity.datastreams[0].model_dump())

        # get the filename again
        filenames = [x.value for x in entity.features if x.name == "filename"]
        filename = filenames[0] if filenames else None

        if filename:
            new_model.filename = filename

        if is_source_submission and source:
            # build up a submission event
            return_model = _submit_binary_event(
                author=author,
                entity=entity,
                filename=filename,
                source=source,
                timestamp=timestamp,
                references=references,
                submit_settings=submit_settings,
                security=security,
                ctx=ctx,
                priv_ctx=priv_ctx,
                expedite=expedite,
                before_publish=before_publish,
            )
            new_model.track_source_references = return_model.track_source_references
        else:
            # parent-child insert
            binary_submit_manual.submit(
                author=author,
                original_source=sources_to_submit[0],
                parent_sha256=parent_sha256,
                entity=entity,
                timestamp=timestamp,
                relationship=relationship,
                submit_settings=submit_settings,
                filename=filename,
                security=security,
                ctx=ctx,
                priv_ctx=priv_ctx,
                expedite=expedite,
                before_publish=before_publish,
            )
        return_val.append(new_model)

    return return_val


async def submit_download_request(
    ctx: context.Context,
    priv_ctx: context.Context,
    sha256: str,
    source: str,
    security: str,
    user: str,
    *,
    references: dict | None = None,
    submit_settings: dict | None = None,
    before_publish: Callable[[], None] | None = None,
) -> bedr_binaries_down.DownloadResponse:
    """Submit a binary download request to dispatcher."""
    if references is None:
        references = dict()
    if submit_settings is None:
        submit_settings = dict()

    try:
        ctx.azsec.check_access(ctx.get_user_access().security.labels, security, raise_error=True)
    except SecurityParseException:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionBadSecurityString,
            ref="Must provide valid security string.",
        ) from None
    except SecurityAccessException as e:
        raise ApiException(
            status_code=HTTP_422_UNPROCESSABLE_CONTENT,
            ref="security greater than user permissions",
            internal=ExceptionCodeEnum.MetastoreBadBinarySubmissionUserSecurity,
            parameters={"inner_exception": str(e)},
        ) from e

    author = azm.Author(category="user", name=user)
    now = pendulum.now(tz=pendulum.UTC)
    download_event = azm.DownloadEvent(
        model_version=azm.CURRENT_MODEL_VERSION,
        kafka_key="meta-temp",  # temporary id so we can create the object
        timestamp=now,
        author=author,
        entity=azm.DownloadEvent.Entity(
            hash=sha256,
        ),
        source=azm.Source(
            security=security,
            name=source,
            timestamp=now,
            references=references,
            path=[],
            settings=submit_settings,
        ),
        action=azm.DownloadAction.Requested,
    )

    if before_publish is not None:
        before_publish()
    resp = ctx.dispatcher.submit_events(events=[download_event], model=azm.ModelType.Download, include_ok=True)

    if len(resp.ok) == 0:
        raise ApiException(
            status_code=HTTP_500_INTERNAL_SERVER_ERROR,
            ref="Dispatcher rejected the submitted events",
            internal=ExceptionCodeEnum.MetastoreBinarySubmitDispatcherRejectedEvent,
            parameters={"response": str(resp)},
        )

    # expedite
    try:
        # write events immediately
        create_download_status(
            priv_ctx,
            [azm.DownloadEvent(**x) for x in resp.ok],
            immediate=True,
        )
    except Exception as e:
        raise ApiException(
            status_code=HTTP_500_INTERNAL_SERVER_ERROR,
            ref="Unable to submit binary event to metastore immediately",
            internal=ExceptionCodeEnum.MetastoreUnableToSubmitBinaryEventImmediately,
            parameters={"inner_exception": str(e)},
        ) from e

    return bedr_binaries_down.DownloadResponse(
        sha256=download_event.entity.hash,
        last_download_security=security,
        last_download_author_name=download_event.author.name,
        last_download_timestamp=download_event.timestamp,
        plugin_statuses=[],
    )
