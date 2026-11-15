from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest
from ddgs.exceptions import DDGSException, TimeoutException
from eventfinder.config import SourceDefinition
from eventfinder.sources import SearchEventSource, SourceFetchError


def settings(**overrides):
    return SimpleNamespace(**{
        "serper_api_key": None,
        "brave_search_api_key": None,
        "tavily_api_key": None,
        "exa_api_key": None,
        **overrides,
    })


def definition():
    return SourceDefinition(name="search", adapter="search", query="Bengaluru AI",
                            search_queries=["Bangalore AI"], allowed_domains=["luma.com"],
                            rate_limit_seconds=0)


@pytest.mark.asyncio
@pytest.mark.parametrize(("error", "expected", "exception_type"), [
    (DDGSException("No results found."), "empty_or_unavailable", "DDGSException"),
    (DDGSException("No results found. sensitive provider detail"), "error", "DDGSException"),
    (RuntimeError("No results found."), "error", "RuntimeError"),
    (TimeoutException("No results found."), "timeout", "TimeoutException"),
    (NameError("sensitive provider detail"), "error", "NameError"),
    (TypeError("sensitive provider detail"), "invalid_response", "TypeError"),
    (type("A" * 100, (Exception,), {})("sensitive provider detail"), "error", "Exception"),
])
async def test_ddgs_exceptions_remain_failed_and_expose_only_bounded_type(
    monkeypatch, error, expected, exception_type
):
    class Failed:
        def __init__(self, **_kwargs):
            pass

        def text(self, *_args, **_kwargs):
            raise error

    monkeypatch.setattr("eventfinder.sources.DDGS", Failed)
    monkeypatch.setattr("eventfinder.sources.get_settings", settings)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(500))) as client:
        source = SearchEventSource(definition(), client)
        with pytest.raises(SourceFetchError) as caught:
            await source.fetch()
    assert caught.value.coverage["provider_attempts"] == [{
        "provider": "ddgs", "status": expected, "exception_type": exception_type,
    }]
    assert caught.value.coverage["search_query"] == "Bengaluru AI"
    assert caught.value.coverage["next_cursor"] == 1
    assert "sensitive" not in str(caught.value)
    assert "sensitive" not in json.dumps(caught.value.coverage)


@pytest.mark.asyncio
async def test_real_returned_empty_list_remains_a_successful_empty_query(monkeypatch):
    class Empty:
        def __init__(self, **_kwargs):
            pass

        def text(self, *_args, **_kwargs):
            return []

    monkeypatch.setattr("eventfinder.sources.DDGS", Empty)
    monkeypatch.setattr("eventfinder.sources.get_settings", settings)
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _request: httpx.Response(500))) as client:
        result = await SearchEventSource(definition(), client).fetch()
    assert result.candidates == []
    assert result.coverage["provider_attempts"] == [{"provider": "ddgs", "status": "empty"}]


@pytest.mark.asyncio
async def test_fallback_http_error_type_is_bounded_and_provider_body_is_not_exposed(monkeypatch):
    class Failed:
        def __init__(self, **_kwargs):
            pass

        def text(self, *_args, **_kwargs):
            raise DDGSException("No results found.")

    monkeypatch.setattr("eventfinder.sources.DDGS", Failed)
    monkeypatch.setattr("eventfinder.sources.get_settings", lambda: settings(serper_api_key="synthetic-secret"))
    async with httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(500, text="synthetic-secret", request=request)
    )) as client:
        with pytest.raises(SourceFetchError) as caught:
            await SearchEventSource(definition(), client).fetch()
    assert caught.value.coverage["provider_attempts"] == [
        {"provider": "ddgs", "status": "empty_or_unavailable", "exception_type": "DDGSException"},
        {"provider": "serper", "status": "provider_error", "status_code": 500,
         "exception_type": "HTTPStatusError"},
    ]
    assert "synthetic-secret" not in str(caught.value)
    assert "synthetic-secret" not in json.dumps(caught.value.coverage)
