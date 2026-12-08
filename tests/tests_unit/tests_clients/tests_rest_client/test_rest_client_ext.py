"""Tests for common_libs.clients.rest_client.ext module"""

import errno
from collections.abc import AsyncIterator, Callable, Generator, Iterable
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import httpx2
import pytest
from httpx2 import TransportError
from pytest_mock import MockFixture

from common_libs.clients.rest_client import RetryPolicy
from common_libs.clients.rest_client.ext import AsyncHTTPClient, SyncHTTPClient
from common_libs.clients.rest_client.rest_client import AsyncRestClient, RestClient
from common_libs.clients.rest_client.retry import BackoffStrategy
from common_libs.clients.rest_client.types import Request, RestResponse, StreamMode
from common_libs.clients.rest_client.utils import get_request_from_exception
from tests.libs.common.fake_clock import FakeClock

pytestmark = [pytest.mark.unittest]

BASE_URL = "http://example.com"


class TestRequestExt:
    """Tests for RequestExt class"""

    def test_build_request_has_extra_attributes(self) -> None:
        """Test that a built request has extra attributes set by _modify_request"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request("GET", "/")
        assert hasattr(request, "retried")
        assert request.retried is None
        assert hasattr(request, "start_time")
        assert request.start_time is None
        assert hasattr(request, "end_time")
        assert request.end_time is None

    def test_standard_http_attributes(self) -> None:
        """Test that standard httpx2 Request attributes are accessible"""
        url = "http://example.com/api"
        request = Request("POST", url)
        assert request.method == "POST"
        assert str(request.url) == url

    def test_modify_request_only_fills_in_missing_attributes(self) -> None:
        """Test that _modify_request leaves an attribute a caller already set untouched, and only fills in the
        ones still missing
        """
        client = SyncHTTPClient(base_url="http://example.com")
        request = Request("GET", "http://example.com/")
        request.request_id = "existing-id"
        request.start_time = datetime.now(tz=UTC)

        client._modify_request(request)

        assert request.request_id == "existing-id"
        assert "X-Request-ID" not in request.headers
        assert request.start_time is not None
        assert request.end_time is None
        assert request.retried is None


class TestRestResponse:
    """Tests for RestResponse dataclass"""

    def test_init_success_response(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test RestResponse initialization with a successful response"""
        mock_resp = mock_response_factory(200)
        rest_response = RestResponse(mock_resp)

        assert rest_response.status_code == 200
        assert rest_response.ok is True
        assert rest_response.request_id == "test-request-id"
        assert rest_response.response_time == 0.1
        assert rest_response.is_stream is False

    def test_init_error_response(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test RestResponse initialization with an error response"""
        mock_resp = mock_response_factory(404)
        rest_response = RestResponse(mock_resp)

        assert rest_response.status_code == 404
        assert rest_response.ok is False

    def test_init_stream_response(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test RestResponse initialization with a streaming response"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        assert rest_response.is_stream is True
        assert rest_response.response is None
        assert rest_response.response_time is None

    def test_failed_stream_response_exposes_error_body(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that RestResponse.response contains the parsed error body for failed streaming responses"""
        expected_body = {"error": "not found"}
        mock_resp = mock_response_factory(404, is_stream=True)
        mock_resp.json.return_value = expected_body
        rest_response = RestResponse(mock_resp)
        assert rest_response.is_stream is True
        assert rest_response.ok is False
        assert rest_response.response == expected_body

    def test_successful_stream_response_has_no_body(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that RestResponse.response is None for successful streaming responses"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)
        assert rest_response.response is None

    def test_raise_for_status_delegates_to_response(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that raise_for_status delegates to the inner response"""
        mock_resp = mock_response_factory(200)
        rest_response = RestResponse(mock_resp)
        rest_response.raise_for_status()
        mock_resp.raise_for_status.assert_called_once()

    def test_stream_raises_for_non_stream_response(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() raises ValueError when response is not a stream"""
        mock_resp = mock_response_factory(200)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="not a stream"):
            next(rest_response.stream())

    def test_stream_invalid_mode_raises_value_error(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() raises ValueError for invalid mode"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="Invalid mode"):
            next(rest_response.stream(mode="invalid"))

    def test_stream_raises_for_non_stream_response_before_iteration(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that stream() raises ValueError as soon as it's called, without requiring iteration"""
        mock_resp = mock_response_factory(200)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="not a stream"):
            rest_response.stream()

    def test_stream_invalid_mode_raises_value_error_before_iteration(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that stream() raises ValueError for an invalid mode as soon as it's called"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="Invalid mode"):
            rest_response.stream(mode="invalid")

    def test_stream_line_mode_with_chunk_size_raises_value_error(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that stream() raises ValueError when chunk_size is given together with line mode"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="chunk size is not supported"):
            rest_response.stream(mode="line", chunk_size=10)

    def test_stream_text_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() in text mode yields whole string chunks, not individual characters"""
        chunks = ["hello", " world"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.iter_text.return_value = iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = list(rest_response.stream(mode="text"))

        assert result == chunks

    def test_stream_bytes_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() in bytes mode yields whole bytes chunks, not individual ints"""
        chunks = [b"foo", b"bar"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.iter_bytes.return_value = iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = list(rest_response.stream(mode="bytes"))

        assert result == chunks

    def test_stream_line_yields_whole_lines(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() in line mode yields whole lines, not individual characters"""
        lines = ["line one", "line two"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.iter_lines.return_value = iter(lines)

        rest_response = RestResponse(mock_resp)
        result = list(rest_response.stream(mode="line"))

        assert result == lines

    def test_stream_raw_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that stream() in raw mode yields whole bytes chunks, not individual ints"""
        chunks = [b"\x00\x01", b"\x02\x03"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.iter_raw.return_value = iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = list(rest_response.stream(mode="raw"))

        assert result == chunks

    async def test_astream_raises_for_non_stream_response(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that astream() raises ValueError as soon as it's called, without requiring iteration"""
        mock_resp = mock_response_factory(200)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="not a stream"):
            rest_response.astream()

    async def test_astream_invalid_mode_raises_value_error(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that astream() raises ValueError for an invalid mode as soon as it's called"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="Invalid mode"):
            rest_response.astream(mode="invalid")

    async def test_astream_line_mode_with_chunk_size_raises_value_error(
        self, mock_response_factory: Callable[..., MagicMock]
    ) -> None:
        """Test that astream() raises ValueError when chunk_size is given together with line mode"""
        mock_resp = mock_response_factory(200, is_stream=True)
        rest_response = RestResponse(mock_resp)

        with pytest.raises(ValueError, match="chunk size is not supported"):
            rest_response.astream(mode="line", chunk_size=10)

    async def test_astream_text_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that astream() in text mode yields whole string chunks, not individual characters"""
        chunks = ["hello", " world"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.aiter_text.return_value = _async_iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = [chunk async for chunk in rest_response.astream(mode="text")]

        assert result == chunks

    async def test_astream_bytes_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that astream() in bytes mode yields whole bytes chunks, not individual ints"""
        chunks = [b"foo", b"bar"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.aiter_bytes.return_value = _async_iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = [chunk async for chunk in rest_response.astream(mode="bytes")]

        assert result == chunks

    async def test_astream_line_yields_whole_lines(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that astream() in line mode yields whole lines, not individual characters"""
        lines = ["line one", "line two"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.aiter_lines.return_value = _async_iter(lines)

        rest_response = RestResponse(mock_resp)
        result = [line async for line in rest_response.astream(mode="line")]

        assert result == lines

    async def test_astream_raw_yields_whole_chunks(self, mock_response_factory: Callable[..., MagicMock]) -> None:
        """Test that astream() in raw mode yields whole bytes chunks, not individual ints"""
        chunks = [b"\x00\x01", b"\x02\x03"]
        mock_resp = mock_response_factory(200, is_stream=True)
        mock_resp.aiter_raw.return_value = _async_iter(chunks)

        rest_response = RestResponse(mock_resp)
        result = [chunk async for chunk in rest_response.astream(mode="raw")]

        assert result == chunks


class TestHTTPClientMixin:
    """Tests for HTTPClientMixin class"""

    def test_call_request_hooks_invokes_hooks(self, mocker: MockFixture) -> None:
        """Test that call_request_hooks calls each registered hook"""
        client = SyncHTTPClient(base_url="http://example.com")
        mock_hook = mocker.MagicMock()

        mock_request = mocker.MagicMock(spec=Request)
        mock_request.extensions = {"hooks": {"request": [mock_hook]}}

        client.call_request_hooks(mock_request)
        mock_hook.assert_called_once_with(mock_request)

    def test_call_request_hooks_no_hooks(self, mocker: MockFixture) -> None:
        """Test that call_request_hooks handles missing hooks gracefully"""
        client = SyncHTTPClient(base_url="http://example.com")
        mock_request = mocker.MagicMock(spec=Request)
        mock_request.extensions = {}

        # Should not raise
        client.call_request_hooks(mock_request)


class TestSyncHTTPClient:
    """Tests for SyncHTTPClient.send()"""

    def test_send_injects_original_request_on_exception(self, mocker: MockFixture) -> None:
        """Test that send() attaches the original request to a raised exception via set_original_request"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request("GET", "/users")
        mocker.patch.object(client, "_send", side_effect=RuntimeError("error"))
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        with pytest.raises(RuntimeError, match="error") as exc_info:
            client.send(request)

        assert get_request_from_exception(exc_info.value) is request

    def test_send_stamps_a_request_never_built_by_this_client(self, mocker: MockFixture) -> None:
        """Test that send() stamps request_id and the X-Request-ID header on a request built outside the
        client (e.g. a plain httpx2.Request handed straight to send())
        """
        client = SyncHTTPClient(base_url="http://example.com")
        request = Request("GET", "http://example.com/")
        mocker.patch.object(client, "_send", return_value=mocker.MagicMock())
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        client.send(request)

        assert request.request_id
        assert request.headers["X-Request-ID"] == request.request_id

    def test_send_reuses_a_caller_supplied_request_id_header(self, mocker: MockFixture) -> None:
        """Test that send() reuses a caller-supplied X-Request-ID header rather than replacing it"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = Request("GET", "http://example.com/", headers={"X-Request-ID": "caller-id"})
        mocker.patch.object(client, "_send", return_value=mocker.MagicMock())
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        client.send(request)

        assert request.request_id == "caller-id"
        assert request.headers["X-Request-ID"] == "caller-id"

    def test_send_does_not_replace_an_already_stamped_request_id(self, mocker: MockFixture) -> None:
        """Test that send() keeps the request_id a prior build_request() call already stamped"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request("GET", "/users")
        original_id = request.request_id
        mocker.patch.object(client, "_send", return_value=mocker.MagicMock())
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        client.send(request)

        assert request.request_id == original_id

    def test_retry_none_disables_503_retry(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that retry_policy=None disables the default 503 retry so the response is returned immediately"""
        client = SyncHTTPClient(base_url="http://example.com", retry_policy=None)
        mock_503 = mock_response_factory(503)
        send_mock = mocker.patch.object(client, "_send", return_value=mock_503)
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        result = client.send(client.build_request("GET", "/"))

        assert result is mock_503
        assert send_mock.call_count == 1

    def test_custom_retry_policy_retries_on_configured_status(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that a custom RetryPolicy with a different status code retries on that code"""
        mocker.patch("time.sleep")
        client = SyncHTTPClient(base_url="http://example.com", retry_policy=RetryPolicy(condition=429, retry_after=0))
        mock_429 = mock_response_factory(429)
        mock_ok = mock_response_factory(200)
        call_count = 0

        def _send_side_effect(request: MagicMock, **kwargs: object) -> MagicMock:
            nonlocal call_count
            call_count += 1
            return mock_429 if call_count == 1 else mock_ok

        mocker.patch.object(client, "_send", side_effect=_send_side_effect)
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        result = client.send(client.build_request("GET", "/"))

        assert result is mock_ok
        assert call_count == 2

    def test_retry_policy_with_backoff_strategy_uses_exponential_delays(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that a RetryPolicy with a BackoffStrategy produces correct exponential sleep delays"""
        sleep_mock = mocker.patch("time.sleep")
        strategy = BackoffStrategy(base=1.0, factor=2.0, jitter=False)
        client = SyncHTTPClient(
            base_url="http://example.com",
            retry_policy=RetryPolicy(condition=503, num_retries=2, retry_after=strategy, safe_methods_only=False),
        )
        mock_503 = mock_response_factory(503)
        mock_ok = mock_response_factory(200)
        call_count = 0

        def _send_side_effect(request: MagicMock, **kwargs: object) -> MagicMock:
            nonlocal call_count
            call_count += 1
            return mock_ok if call_count == 3 else mock_503

        mocker.patch.object(client, "_send", side_effect=_send_side_effect)
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        result = client.send(client.build_request("GET", "/"))

        assert result is mock_ok
        assert sleep_mock.call_count == 2
        assert sleep_mock.call_args_list[0][0][0] == pytest.approx(1.0)  # attempt 0
        assert sleep_mock.call_args_list[1][0][0] == pytest.approx(2.0)  # attempt 1

    def test_retry_policy_with_backoff_strategy_respects_retry_after_header(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that a RetryPolicy with BackoffStrategy(honor_retry_after=True) honors the Retry-After header"""
        sleep_mock = mocker.patch("time.sleep")
        strategy = BackoffStrategy(base=1.0, factor=2.0, jitter=False, honor_retry_after=True)
        client = SyncHTTPClient(
            base_url="http://example.com",
            retry_policy=RetryPolicy(condition=503, num_retries=1, retry_after=strategy, safe_methods_only=False),
        )
        mock_503 = mock_response_factory(503)
        mock_503.headers = {"Retry-After": "20"}
        mock_ok = mock_response_factory(200)
        call_count = 0

        def _send_side_effect(request: MagicMock, **kwargs: object) -> MagicMock:
            nonlocal call_count
            call_count += 1
            return mock_ok if call_count == 2 else mock_503

        mocker.patch.object(client, "_send", side_effect=_send_side_effect)
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        result = client.send(client.build_request("GET", "/"))

        assert result is mock_ok
        sleep_mock.assert_called_once_with(pytest.approx(20.0))


class TestAsyncHTTPClient:
    """Tests for AsyncHTTPClient.send()"""

    async def test_send_injects_original_request_on_exception(self, mocker: MockFixture) -> None:
        """Test that send() attaches the original request to a raised exception via set_original_request"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = client.build_request("GET", "/users")
            mocker.patch.object(client, "_send", new_callable=AsyncMock, side_effect=RuntimeError("error"))
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            with pytest.raises(RuntimeError, match="error") as exc_info:
                await client.send(request)

        assert get_request_from_exception(exc_info.value) is request

    async def test_send_stamps_a_request_never_built_by_this_client(self, mocker: MockFixture) -> None:
        """Test that send() stamps request_id and the X-Request-ID header on a request built outside the
        client (e.g. a plain httpx2.Request handed straight to send())
        """
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = Request("GET", "http://example.com/")
            mocker.patch.object(client, "_send", new_callable=AsyncMock, return_value=mocker.MagicMock())
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            await client.send(request)

        assert request.request_id
        assert request.headers["X-Request-ID"] == request.request_id

    async def test_send_reuses_a_caller_supplied_request_id_header(self, mocker: MockFixture) -> None:
        """Test that send() reuses a caller-supplied X-Request-ID header rather than replacing it"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = Request("GET", "http://example.com/", headers={"X-Request-ID": "caller-id"})
            mocker.patch.object(client, "_send", new_callable=AsyncMock, return_value=mocker.MagicMock())
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            await client.send(request)

        assert request.request_id == "caller-id"
        assert request.headers["X-Request-ID"] == "caller-id"

    async def test_send_does_not_replace_an_already_stamped_request_id(self, mocker: MockFixture) -> None:
        """Test that send() keeps the request_id a prior build_request() call already stamped"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = client.build_request("GET", "/users")
            original_id = request.request_id
            mocker.patch.object(client, "_send", new_callable=AsyncMock, return_value=mocker.MagicMock())
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            await client.send(request)

        assert request.request_id == original_id

    async def test_retry_none_disables_503_retry(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that retry_policy=None disables the default 503 retry so the response is returned immediately"""
        async with AsyncHTTPClient(base_url="http://example.com", retry_policy=None) as client:
            mock_503 = mock_response_factory(503)
            send_mock = mocker.patch.object(client, "_send", new_callable=AsyncMock, return_value=mock_503)
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            result = await client.send(client.build_request("GET", "/"))

        assert result is mock_503
        assert send_mock.call_count == 1

    async def test_retry_policy_with_backoff_strategy_uses_exponential_delays(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """Test that an async RetryPolicy with a BackoffStrategy produces correct exponential sleep delays"""
        sleep_mock = mocker.patch("asyncio.sleep", new_callable=AsyncMock)
        strategy = BackoffStrategy(base=1.0, factor=2.0, jitter=False)
        async with AsyncHTTPClient(
            base_url="http://example.com",
            retry_policy=RetryPolicy(condition=503, num_retries=2, retry_after=strategy, safe_methods_only=False),
        ) as client:
            mock_503 = mock_response_factory(503)
            mock_ok = mock_response_factory(200)
            call_count = 0

            def _send_side_effect(request: MagicMock, **kwargs: object) -> MagicMock:
                nonlocal call_count
                call_count += 1
                return mock_ok if call_count == 3 else mock_503

            mocker.patch.object(client, "_send", new_callable=AsyncMock, side_effect=_send_side_effect)
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            result = await client.send(client.build_request("GET", "/"))

        assert result is mock_ok
        assert sleep_mock.call_count == 2
        assert sleep_mock.call_args_list[0][0][0] == pytest.approx(1.0)  # attempt 0
        assert sleep_mock.call_args_list[1][0][0] == pytest.approx(2.0)  # attempt 1

    async def test_retry_policy_with_backoff_strategy_respects_retry_after_header(
        self, mock_response_factory: Callable[..., MagicMock], mocker: MockFixture
    ) -> None:
        """
        Test that an async RetryPolicy with BackoffStrategy(honor_retry_after=True) honors the Retry-After header
        """
        sleep_mock = mocker.patch("asyncio.sleep", new_callable=AsyncMock)
        strategy = BackoffStrategy(base=1.0, factor=2.0, jitter=False, honor_retry_after=True)
        async with AsyncHTTPClient(
            base_url="http://example.com",
            retry_policy=RetryPolicy(condition=503, num_retries=1, retry_after=strategy, safe_methods_only=False),
        ) as client:
            mock_503 = mock_response_factory(503)
            mock_503.headers = {"Retry-After": "20"}
            mock_ok = mock_response_factory(200)
            call_count = 0

            def _send_side_effect(request: MagicMock, **kwargs: object) -> MagicMock:
                nonlocal call_count
                call_count += 1
                return mock_ok if call_count == 2 else mock_503

            mocker.patch.object(client, "_send", new_callable=AsyncMock, side_effect=_send_side_effect)
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            result = await client.send(client.build_request("GET", "/"))

        assert result is mock_ok
        sleep_mock.assert_called_once_with(pytest.approx(20.0))


class TestConnectionResetReconnect:
    """Tests for connection-reset reconnect behavior in both sync and async clients"""

    def _make_reset_error(self) -> TransportError:
        cause = OSError(errno.ECONNRESET, "socket error")
        err = TransportError("transport failed")
        err.__cause__ = cause
        return err

    @pytest.mark.parametrize("method", ["GET", "QUERY"])
    def test_sync_safe_method_reconnects_on_reset(self, mocker: MockFixture, method: str) -> None:
        """Test that a safe-method (GET, QUERY) request is automatically retried after a connection reset"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request(method, "/data")
        mock_response = mocker.MagicMock()
        send_mock = mocker.patch.object(client, "_send", side_effect=[self._make_reset_error(), mock_response])
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        result = client.send(request)

        assert result is mock_response
        assert send_mock.call_count == 2

    def test_sync_non_safe_method_raises_on_reset(self, mocker: MockFixture) -> None:
        """Test that a non-safe method (POST) is NOT retried on connection reset to avoid double-submit"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request("POST", "/submit")
        send_mock = mocker.patch.object(client, "_send", side_effect=self._make_reset_error())
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        with pytest.raises(TransportError):
            client.send(request)

        assert send_mock.call_count == 1

    def test_sync_safe_method_does_not_reconnect_on_non_reset(self, mocker: MockFixture) -> None:
        """Test that a non-reset TransportError on a safe method propagates without reconnecting"""
        client = SyncHTTPClient(base_url="http://example.com")
        request = client.build_request("GET", "/data")
        send_mock = mocker.patch.object(client, "_send", side_effect=TransportError("boom"))
        mocker.patch("common_libs.clients.rest_client.ext.logger")

        with pytest.raises(TransportError):
            client.send(request)

        assert send_mock.call_count == 1

    @pytest.mark.parametrize("method", ["GET", "QUERY"])
    async def test_async_safe_method_reconnects_on_reset(self, mocker: MockFixture, method: str) -> None:
        """Test that an async safe-method (GET, QUERY) request is automatically retried after a connection reset"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = client.build_request(method, "/data")
            mock_response = mocker.MagicMock()
            send_mock = mocker.patch.object(
                client,
                "_send",
                new_callable=AsyncMock,
                side_effect=[self._make_reset_error(), mock_response],
            )
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            result = await client.send(request)

        assert result is mock_response
        assert send_mock.call_count == 2

    async def test_async_non_safe_method_raises_on_reset(self, mocker: MockFixture) -> None:
        """Test that an async non-safe method (POST) is NOT retried on connection reset"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = client.build_request("POST", "/submit")
            send_mock = mocker.patch.object(
                client, "_send", new_callable=AsyncMock, side_effect=self._make_reset_error()
            )
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            with pytest.raises(TransportError):
                await client.send(request)

        assert send_mock.call_count == 1

    async def test_async_safe_method_does_not_reconnect_on_non_reset(self, mocker: MockFixture) -> None:
        """Test that a non-reset TransportError on an async safe method propagates without reconnecting"""
        async with AsyncHTTPClient(base_url="http://example.com") as client:
            request = client.build_request("GET", "/data")
            send_mock = mocker.patch.object(client, "_send", new_callable=AsyncMock, side_effect=TransportError("boom"))
            mocker.patch("common_libs.clients.rest_client.ext.logger")

            with pytest.raises(TransportError):
                await client.send(request)

        assert send_mock.call_count == 1


def _mock_response(status_code: int, headers: dict[str, str] | None = None) -> httpx2.Response:
    """Build a stream-backed httpx2.Response for a MockTransport handler

    The client reads it after the transport returns it, the same way as a response from the network.

    :param status_code: HTTP status code.
    :param headers: Response headers, e.g. `Location` for a redirect.
    """
    return httpx2.Response(status_code, stream=httpx2.ByteStream(b"{}"), headers=headers)


class TestRequestIdAcrossDispatch:
    """Tests that request_id survives the dispatch paths beyond a single top-level send(): redirects, retries,
    and a request an auth flow builds from scratch
    """

    def test_redirect_reuses_the_original_request_id(self) -> None:
        """Test that a redirect hop is dispatched with the same request_id as the request that received it"""
        seen_request_ids: list[str] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            seen_request_ids.append(request.headers["X-Request-ID"])
            if request.url.path == "/old":
                return _mock_response(302, headers={"Location": "/new"})
            return _mock_response(200)

        with RestClient(
            BASE_URL, retry_policy=None, follow_redirects=True, transport=httpx2.MockTransport(handler)
        ) as client:
            r = client.get("/old")

        assert len(seen_request_ids) == 2
        assert seen_request_ids[0] == seen_request_ids[1]
        assert r.request_id == seen_request_ids[1]

    def test_retry_chains_the_failed_attempts_request_id(self) -> None:
        """Test that a retried request's `retried` snapshot preserves the failed attempt's request_id"""
        call_count = 0

        def handler(request: httpx2.Request) -> httpx2.Response:
            nonlocal call_count
            call_count += 1
            return _mock_response(503) if call_count == 1 else _mock_response(200)

        retry_policy = RetryPolicy(condition=503, retry_after=0)
        with RestClient(BASE_URL, retry_policy=retry_policy, transport=httpx2.MockTransport(handler)) as client:
            r = client.get("/data")

        assert r.request.retried is not None
        assert r.request.retried.request_id == r.request_id

    def test_a_request_an_auth_flow_builds_from_scratch_still_gets_a_request_id(self) -> None:
        """Test that a request a custom auth callable constructs anew, rather than mutating the one it was
        given, still reaches the wire with a request_id stamped on it
        """

        def replace_request(request: httpx2.Request) -> httpx2.Request:
            return httpx2.Request(request.method, request.url)

        def handler(request: httpx2.Request) -> httpx2.Response:
            assert request.headers["X-Request-ID"]
            return _mock_response(200)

        with RestClient(
            BASE_URL, auth=replace_request, retry_policy=None, transport=httpx2.MockTransport(handler)
        ) as client:
            r = client.get("/data")

        assert r.request.request_id

    async def test_async_redirect_reuses_the_original_request_id(self) -> None:
        """Test that a redirect hop is dispatched with the same request_id as the request that received it
        (async)
        """
        seen_request_ids: list[str] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            seen_request_ids.append(request.headers["X-Request-ID"])
            if request.url.path == "/old":
                return _mock_response(302, headers={"Location": "/new"})
            return _mock_response(200)

        async with AsyncRestClient(
            BASE_URL, retry_policy=None, follow_redirects=True, transport=httpx2.MockTransport(handler)
        ) as client:
            r = await client.get("/old")

        assert len(seen_request_ids) == 2
        assert seen_request_ids[0] == seen_request_ids[1]
        assert r.request_id == seen_request_ids[1]

    async def test_async_retry_chains_the_failed_attempts_request_id(self) -> None:
        """Test that a retried request's `retried` snapshot preserves the failed attempt's request_id (async)"""
        call_count = 0

        def handler(request: httpx2.Request) -> httpx2.Response:
            nonlocal call_count
            call_count += 1
            return _mock_response(503) if call_count == 1 else _mock_response(200)

        retry_policy = RetryPolicy(condition=503, retry_after=0)
        async with AsyncRestClient(
            BASE_URL, retry_policy=retry_policy, transport=httpx2.MockTransport(handler)
        ) as client:
            r = await client.get("/data")

        assert r.request.retried is not None
        assert r.request.retried.request_id == r.request_id


class _BodyReadingAuth(httpx2.Auth):
    """Auth that makes httpx2 read every response body, even for a streaming call"""

    requires_response_body = True

    def auth_flow(self, request: httpx2.Request) -> Generator[httpx2.Request, httpx2.Response]:
        yield request


@pytest.fixture
def fake_clock(mocker: MockFixture) -> FakeClock:
    """A clock that replaces the real one where httpx2 times a request, so that time passes only when a transport
    sleeps
    """
    clock = FakeClock()
    mocker.patch("httpx2._client.time", new=clock)
    return clock


def _slow_transport(clock: FakeClock, seconds: float) -> httpx2.MockTransport:
    """Build a transport that takes the given time to return a preloaded response"""

    def handler(request: httpx2.Request) -> httpx2.Response:
        clock.sleep(seconds)
        return httpx2.Response(200, json={"a": 1})

    return httpx2.MockTransport(handler)


class TestPreloadedResponse:
    """Tests for responses that a transport returns already read, such as `httpx2.Response(json=...)`"""

    def test_response_time_is_measured_around_the_transport_call(self, fake_clock: FakeClock) -> None:
        """Test that a preloaded response gets the time spent in the transport as its response time"""
        transport = _slow_transport(fake_clock, 1.5)

        with RestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            r = client.get("/data")

        assert r.response == {"a": 1}
        assert r.response_time == 1.5

    async def test_async_response_time_is_measured_around_the_transport_call(self, fake_clock: FakeClock) -> None:
        """Test that a preloaded response gets the time spent in the transport as its response time (async)"""
        transport = _slow_transport(fake_clock, 1.5)

        async with AsyncRestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            r = await client.get("/data")

        assert r.response == {"a": 1}
        assert r.response_time == 1.5

    def test_every_redirect_hop_gets_its_own_response_time(self, fake_clock: FakeClock) -> None:
        """Test that each preloaded response of a redirect chain is timed separately"""

        def handler(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/old":
                fake_clock.sleep(0.5)
                return httpx2.Response(302, headers={"Location": "/new"})
            fake_clock.sleep(2.0)
            return httpx2.Response(200, json={})

        with RestClient(
            BASE_URL, retry_policy=None, follow_redirects=True, transport=httpx2.MockTransport(handler)
        ) as client:
            r = client.get("/old")

        elapsed_per_hop = [hop.elapsed for hop in [*r._response.history, r._response]]
        expected = [timedelta(seconds=0.5), timedelta(seconds=2)]
        assert elapsed_per_hop == expected, "A redirect hop did not get the time its own transport call took"

    def test_elapsed_time_set_by_the_transport_is_kept(self) -> None:
        """Test that a transport can set the elapsed time of a preloaded response itself"""

        def handler(request: httpx2.Request) -> httpx2.Response:
            response = httpx2.Response(200, json={})
            response.elapsed = timedelta(seconds=5)
            return response

        with RestClient(BASE_URL, retry_policy=None, transport=httpx2.MockTransport(handler)) as client:
            r = client.get("/data")

        assert r.response_time == 5.0, "The elapsed time set by the transport was overwritten"

    def test_open_stream_backed_response_has_no_elapsed_time_yet(self) -> None:
        """Test that a response the client has not read is not given an elapsed time early"""
        transport = httpx2.MockTransport(lambda request: _mock_response(200))

        with RestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            with client.stream("GET", "/data") as r:
                with pytest.raises(RuntimeError, match="elapsed"):
                    r._response.elapsed

    @pytest.mark.parametrize(
        ("mode", "expected_chunks"),
        [("text", ["one\ntwo"]), ("bytes", [b"one\ntwo"]), ("line", ["one", "two"])],
    )
    def test_stream_call_yields_a_stream_response(self, mode: StreamMode, expected_chunks: list[str | bytes]) -> None:
        """Test that a streaming call returns a stream response that can be iterated"""
        transport = httpx2.MockTransport(lambda request: httpx2.Response(200, content=b"one\ntwo"))

        with RestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            with client.stream("GET", "/data") as r:
                assert r.is_stream
                chunks = list(r.stream(mode))

        assert r.response is None
        assert r.response_time is None
        assert chunks == expected_chunks

    async def test_async_stream_call_yields_a_stream_response(self) -> None:
        """Test that a streaming call returns a stream response that can be iterated (async)"""
        transport = httpx2.MockTransport(lambda request: httpx2.Response(200, content=b"one\ntwo"))

        async with AsyncRestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            async with client.stream("GET", "/data") as r:
                assert r.is_stream
                lines = [line async for line in r.astream("line")]

        assert r.response is None
        assert lines == ["one", "two"]

    def test_failed_stream_call_exposes_the_error_data(self) -> None:
        """Test that a failed streaming call still exposes the error data"""
        transport = httpx2.MockTransport(lambda request: httpx2.Response(404, json={"error": "not found"}))

        with RestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            with client.stream("GET", "/data") as r:
                assert r.is_stream

        assert r.response == {"error": "not found"}

    def test_stream_call_yields_a_stream_response_when_an_auth_read_the_body(self) -> None:
        """Test that a streaming call returns a stream response even after an auth has read the body"""
        transport = httpx2.MockTransport(lambda request: httpx2.Response(200, stream=httpx2.ByteStream(b"one\ntwo")))

        with RestClient(BASE_URL, auth=_BodyReadingAuth(), retry_policy=None, transport=transport) as client:
            with client.stream("GET", "/data") as r:
                assert r.is_stream
                lines = list(r.stream("line"))

        assert r.response is None
        assert lines == ["one", "two"]

    def test_raw_stream_of_a_preloaded_response_is_unavailable(self) -> None:
        """Test that the raw mode fails for a response whose body was already read, since the raw bytes are gone"""
        transport = httpx2.MockTransport(lambda request: httpx2.Response(200, json={}))

        with RestClient(BASE_URL, retry_policy=None, transport=transport) as client:
            with client.stream("GET", "/data") as r:
                assert r.is_stream
                with pytest.raises(httpx2.StreamConsumed):
                    list(r.stream("raw"))


async def _async_iter(items: Iterable[str | bytes]) -> AsyncIterator[str | bytes]:
    """Build an async iterator from `items`, for mocking httpx2's `aiter_*` methods"""
    for item in items:
        yield item
