"""Dangerous system actions we don't want in a deployed code base."""

import functools

from azul_bedrock.models_auth import Credentials, UserInfo, ApiAccessEnum
from fastapi import Depends, FastAPI, Request
from starlette.testclient import TestClient

from azul_metastore import context, settings
from azul_metastore.common import search_data
from tests.support import auth
from azul_bedrock import exceptions_bedrock
from azul_bedrock import exceptions_metastore
from azul_bedrock.dispatcher import DispatcherAPI
from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException, BaseAzulException


def set_token(request: Request) -> UserInfo:
    """Ignore input and return static token."""
    user: str = request.headers.get("x-test-user", "high_all")
    extra_roles = []
    api_access: list[ApiAccessEnum] = []
    if user == "writer":
        creds = settings.get_writer_creds()
        api_access = [ApiAccessEnum.All]
        extra_roles = ["admin"]
    elif user in auth.Auth.users:
        creds = auth.Auth.users[user].creds
        api_access = auth.Auth.users[user].api_access
    else:
        raise BaseAzulException(f"unknown user {user}")
    data = {
        "exp": -1,
        "token_type": "Bearer",
        "preferred_username": user,
        "org": "test",
        "roles": ["validated"] + extra_roles,
    }
    request.state.user_info = UserInfo(
        username=user,
        org="test",
        email="",
        roles=["validated"] + extra_roles,
        decoded=data,
        credentials=creds,
        api_access=api_access,
        unique_id=user,
    )
    return request.state.user_info


def get_app():
    """Get a client for testing metastore routes."""
    from azul_metastore.restapi import (
        binaries,
        binaries_data,
        binaries_download,
        binaries_submit,
        features,
        me,
        plugins,
        purge,
        sources,
        statistics,
        status,
    )

    app = FastAPI(
        title="Azul",
        version="test",
        openapi_url=f"/api/openapi.json",
        docs_url=None,
        redoc_url=None,
        dependencies=[Depends(set_token)],
    )
    app.include_router(binaries_submit.router)
    app.include_router(binaries_data.router)
    app.include_router(binaries_download.router)
    app.include_router(binaries.router)
    app.include_router(features.router)
    app.include_router(me.router)
    app.include_router(plugins.router)
    app.include_router(purge.router)
    app.include_router(sources.router)
    app.include_router(statistics.router)
    app.include_router(status.router)
    client = TestClient(app)

    return client


class System:
    def __init__(self, partition: str):
        # self.test_index = f"azul.{partition}.*"
        self.index_base = f"azul.{partition}*"
        self.index_opened = f"azul.o.{partition}*"
        self.index_closed = f"azul.x.{partition}*"
        self.patterns = [self.index_base, self.index_opened, self.index_closed]

    def flush(self):
        """Index all documents to allow search."""
        # self.es_admin.indices.refresh(index=self.test_index)
        self.writer.refresh()

    @property
    def es_admin(self):
        """Get admin opensearch object."""
        return search_data.credentials_to_es(settings.get_writer_creds())

    def delete_all_docs(self):
        """Delete all documents in opensearch (under azul.partition), leave indices untouched."""
        self.flush()
        self.es_admin.delete_by_query(
            index=self.patterns,
            body={"query": {"match_all": {}}},
            ignore=404,
            allow_no_indices=True,
        )
        self.flush()

    def delete_indexes(self):
        """Delete all indices and templates beginning with azul.partition."""
        self.es_admin.indices.delete(index=self.patterns, ignore=[404])
        self.es_admin.indices.delete_template(name=self.index_base, ignore=[404])
        self.es_admin.indices.delete_alias(index=self.index_opened, name="*", ignore=[404])
        self.es_admin.indices.delete_alias(index=self.index_closed, name="*", ignore=[404])

    @property
    def writer(self):
        """Get writer context."""
        return self.get_ctx_with_api_access(settings.get_writer_creds(), [ApiAccessEnum.All])

    def get_ctx_with_api_access(self, creds: Credentials, api_access: list[ApiAccessEnum]) -> context.Context:
        """Create context using creds."""
        user_info = UserInfo(username=creds.unique, unique_id=creds.unique, api_access=[ApiAccessEnum.All])
        sd = search_data.SearchData(credentials=creds, security_exclude=[], security_include=[])
        return self.base.copy_with(user_info=user_info, sd=sd)

    @property
    @functools.lru_cache()
    def base(self):
        return context.get_general_context()

    def setup(self, *, delete_existing=False):
        """Initialise opensearch."""
        if delete_existing:
            self.delete_indexes()
        self.writer.man.initialise(self.writer.sd, force=False)
