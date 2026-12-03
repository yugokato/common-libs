"""Tests for the type parameter of common_libs.clients.rest_client.types.RestResponse"""

from datetime import timedelta
from typing import get_args, get_origin

import httpx2
import pytest

from common_libs.clients.rest_client import RestResponse

pytestmark = [pytest.mark.unittest]

DATA = {"id": 1}


def make_httpx_response() -> httpx2.Response:
    """Build a real `httpx2.Response` with the attributes the REST client adds to it"""
    request = httpx2.Request("GET", "http://example.com/api/items")
    request.request_id = "test-request-id"
    response = httpx2.Response(200, json=DATA, request=request)
    response.is_stream = False
    response.elapsed = timedelta(seconds=0.1)
    return response


class TestTypeParameter:
    """Tests for the type parameter that describes the response data"""

    def test_accepts_a_type_argument(self) -> None:
        """Test that `RestResponse` can be given a type argument in an annotation"""
        alias = RestResponse[int]
        assert get_origin(alias) is RestResponse
        assert get_args(alias) == (int,)

    def test_type_argument_does_not_change_the_response(self) -> None:
        """Test that building a response through a type argument gives an ordinary `RestResponse`"""
        r = RestResponse[int](make_httpx_response())
        assert type(r) is RestResponse
        assert r.response == DATA
