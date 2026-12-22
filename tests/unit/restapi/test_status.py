"""Tests for dispatcher-backed system status and mutation protection."""

from unittest import IsolatedAsyncioTestCase, mock

from azul_bedrock.exception_enums import ExceptionCodeEnum
from azul_bedrock.exceptions_bedrock import ApiException, DispatcherApiException
from azul_bedrock.models_restapi.dispatcher import DispatcherStatusEvent, DispatcherStatusResponse
from fastapi import FastAPI, Response
from fastapi.testclient import TestClient

from azul_metastore.restapi import binaries, binaries_download, binaries_submit, features, purge, statistics, status


class TestSystemStatus(IsolatedAsyncioTestCase):
    """Check status transitions and reject mutations before performing writes."""

    def setUp(self):
        status._get_cached_dispatcher_status.cache.clear()
        self.settings = mock.Mock(readonly_mode=False)
        self.ctx = mock.Mock()
        self.ctx.dispatcher.async_get_status = mock.AsyncMock()
        self.healthy = DispatcherStatusResponse(statuses=[])
        self.paused = DispatcherStatusResponse(
            statuses=[DispatcherStatusEvent(type="plugins_paused", reason="restore", message="Paused")]
        )
        self.set_status(self.healthy)
        for patch in (
            mock.patch.object(status, "get_metastore_settings", return_value=self.settings),
            mock.patch.object(status, "_get_base", return_value=self.ctx),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        app = FastAPI()
        app.include_router(status.router)
        app.include_router(statistics.router)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)

    def set_status(self, response):
        status._get_cached_dispatcher_status.cache.clear()
        self.ctx.dispatcher.get_status.return_value = response
        self.ctx.dispatcher.async_get_status.return_value = response

    def test_status_transitions(self):
        for response, readonly in ((self.healthy, False), (self.paused, True), (self.healthy, False)):
            self.set_status(response)
            with self.subTest(readonly=readonly):
                result = self.client.get("/v0/status")
                self.assertEqual(result.status_code, 200)
                self.assertEqual(result.json(), {**response.model_dump(), "read_only": readonly})
                self.assertEqual(result.headers["Cache-Control"], "no-store")
                legacy = self.client.get("/v0/readonly")
                self.assertEqual(legacy.status_code, 200)
                self.assertIs(legacy.json(), readonly)

    async def test_admin_readonly(self):
        self.settings.readonly_mode = True
        self.assertTrue(self.client.get("/v0/status").json()["read_only"])
        self.assertTrue(self.client.get("/v0/readonly").json())
        self.ctx.dispatcher.reset_mock()
        with self.assertRaises(ApiException) as sync_error:
            status.ensure_writable(self.ctx)
        with self.assertRaises(ApiException) as async_error:
            await status.async_ensure_writable(self.ctx)
        self.assertEqual(sync_error.exception.status_code, 423)
        self.assertEqual(async_error.exception.status_code, 423)
        self.ctx.dispatcher.get_status.assert_not_called()
        self.ctx.dispatcher.async_get_status.assert_not_called()

    async def test_unknown_status_does_not_block(self):
        self.set_status(DispatcherStatusResponse(statuses=[DispatcherStatusEvent(type="storage_warning")]))
        self.assertFalse(self.client.get("/v0/status").json()["read_only"])
        status.ensure_writable(self.ctx)
        await status.async_ensure_writable(self.ctx)

    async def test_unavailable_dispatcher(self):
        error = DispatcherApiException(internal=ExceptionCodeEnum.DPGetStatusUnableToContactDP)
        self.ctx.dispatcher.get_status.side_effect = error
        self.ctx.dispatcher.async_get_status.side_effect = error
        for path in ("/v0/status", "/v0/readonly"):
            self.assertEqual(self.client.get(path).status_code, 503)
        with self.assertRaises(ApiException) as sync_error:
            status.ensure_writable(self.ctx)
        with self.assertRaises(ApiException) as async_error:
            await status.async_ensure_writable(self.ctx)
        self.assertEqual(sync_error.exception.status_code, 503)
        self.assertEqual(async_error.exception.status_code, 503)

    async def test_all_mutations_blocked_during_pause(self):
        self.set_status(self.paused)
        # These endpoints must reject the request before using any submitted data or writing state.
        for endpoint, kwargs in (
            (binaries_submit.submit_binary_to_source, {"request": None}),
            (binaries_submit.submit_binary_to_source_dataless, {"request": None}),
            (binaries_submit.submit_child_binary_to_source, {"request": None}),
            (binaries_submit.submit_child_binary_to_source_dataless, {"request": None}),
            (binaries_submit.expedite_processing, {}),
            (binaries_download.submit_binary_download_request, {"request": None}),
        ):
            with self.subTest(endpoint=endpoint.__name__), self.assertRaises(ApiException) as error:
                await endpoint(resp=Response(), ctx=self.ctx, **kwargs)
            self.assertEqual(error.exception.status_code, 423)
            self.assertEqual(error.exception.detail["internal"], ExceptionCodeEnum.MetastoreReadOnlyMode)
        for endpoint, kwargs in (
            (binaries.create_tag_on_binary, {"tag": "test"}),
            (binaries.create_tag_on_binary_bulk, {"tag": "test"}),
            (binaries.delete_tag_on_binary, {"tag": "test"}),
            (features.create_feature_value_tag, {"tag": "test", "feature": "f", "value": "v"}),
            (features.delete_feature_value_tag, {"tag": "test", "feature": "f", "value": "v"}),
            (purge.purge_submission, {"track_source_references": "test", "purge": True}),
            (purge.purge_link, {"purge": True}),
        ):
            with self.subTest(endpoint=endpoint.__name__), self.assertRaises(ApiException) as error:
                endpoint(resp=Response(), ctx=self.ctx, **kwargs)
            self.assertEqual(error.exception.status_code, 423)
        self.ctx.validate_user_security.assert_not_called()
        self.set_status(self.healthy)
        status.ensure_writable(self.ctx)
        await status.async_ensure_writable(self.ctx)

    def test_pause_between_expedite_batches(self):
        from azul_metastore.query.binary2 import binary_expedite

        self.ctx.dispatcher.get_status.side_effect = [self.healthy, self.paused]
        with mock.patch.object(binary_expedite, "_yield_expedite_events", return_value=iter([["first"], ["second"]])):
            with self.assertRaises(ApiException) as error:
                binary_expedite.expedite_processing(
                    self.ctx, self.ctx, "a" * 64, False, "", before_publish=lambda: status.ensure_writable(self.ctx)
                )
        self.assertEqual(error.exception.status_code, 423)
        self.ctx.dispatcher.submit_events.assert_called_once()
        self.assertEqual(self.ctx.dispatcher.submit_events.call_args.args[0], ["first"])

    def test_purge_simulations_remain_available(self):
        self.set_status(self.paused)
        with mock.patch.object(purge.qpurge, "Purger") as purger, mock.patch.object(purge.qr, "fr"):
            purge.purge_submission(
                resp=Response(), track_source_references="test", timestamp="2020-01-01", purge=False, ctx=self.ctx
            )
            purge.purge_link(resp=Response(), track_link="test", purge=False, ctx=self.ctx)
        purger.return_value.purge_submission.assert_called_once_with(
            track_source_references="test", timestamp="2020-01-01", purge=False
        )
        purger.return_value.purge_link.assert_called_once_with(track_link="test", purge=False)
        self.ctx.dispatcher.get_status.assert_not_called()
