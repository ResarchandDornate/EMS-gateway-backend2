"""Provider-selection + MSG91 delivery tests (no network, no DB).

Locks the OtpDeliveryProvider factory contract and the MSG91 Flow API request
(payload shape, mobile normalization, auth header, error handling). httpx is
mocked so no network is touched; the coroutines run on stdlib asyncio.run so
they assert the same whether or not pytest-asyncio is installed.
"""
import asyncio
import types

import pytest

import src.auth.otp_provider as mod
from src.auth.otp_provider import MockOtpProvider, Msg91OtpProvider, get_otp_provider


def _provider(monkeypatch, value):
    monkeypatch.setattr(mod, "get_settings",
                        lambda: types.SimpleNamespace(otp_provider=value))


def _msg91_settings(monkeypatch, **over):
    base = dict(
        msg91_auth_key="AUTHKEY123",
        msg91_base_url="https://control.msg91.com/api/v5/flow",
        msg91_sms_template_id="6b0fea956dc7ddeec2030f02",
    )
    base.update(over)
    monkeypatch.setattr(mod, "get_settings", lambda: types.SimpleNamespace(**base))


class _FakeResp:
    def __init__(self, status_code=200, body=None, text="ok"):
        self.status_code = status_code
        self._body = body if body is not None else {"type": "success"}
        self.text = text

    def json(self):
        return self._body


class _FakeClient:
    """Async context manager capturing the single post() call."""
    captured = {}

    def __init__(self, *a, **kw):
        type(self).captured["init_kwargs"] = kw

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def post(self, url, json=None, headers=None):
        type(self).captured.update(url=url, json=json, headers=headers)
        return type(self).response


# ---- factory ---------------------------------------------------------------

def test_factory_returns_mock_for_mock(monkeypatch):
    _provider(monkeypatch, "mock")
    assert isinstance(get_otp_provider(), MockOtpProvider)


def test_factory_returns_msg91_for_msg91(monkeypatch):
    _provider(monkeypatch, "msg91")
    assert isinstance(get_otp_provider(), Msg91OtpProvider)


# ---- MSG91 send_sms happy path ---------------------------------------------

def test_msg91_send_sms_builds_flow_request(monkeypatch):
    _msg91_settings(monkeypatch)
    _FakeClient.captured = {}
    _FakeClient.response = _FakeResp(200, {"type": "success"})
    monkeypatch.setattr(mod.httpx, "AsyncClient", _FakeClient)

    asyncio.run(Msg91OtpProvider().send_sms("9623933527", "482913"))

    cap = _FakeClient.captured
    assert cap["url"] == "https://control.msg91.com/api/v5/flow"
    assert cap["json"]["template_id"] == "6b0fea956dc7ddeec2030f02"
    assert cap["json"]["recipients"][0]["mobiles"] == "919623933527"
    assert cap["json"]["recipients"][0]["otp"] == "482913"
    assert cap["headers"]["authkey"] == "AUTHKEY123"


def test_msg91_mobile_already_country_coded(monkeypatch):
    _msg91_settings(monkeypatch)
    _FakeClient.captured = {}
    _FakeClient.response = _FakeResp(200, {"type": "success"})
    monkeypatch.setattr(mod.httpx, "AsyncClient", _FakeClient)

    asyncio.run(Msg91OtpProvider().send_sms("+91 96239 33527", "111222"))
    assert _FakeClient.captured["json"]["recipients"][0]["mobiles"] == "919623933527"


# ---- MSG91 error handling --------------------------------------------------

def test_msg91_raises_without_config(monkeypatch):
    _msg91_settings(monkeypatch, msg91_auth_key=None)
    with pytest.raises(RuntimeError):
        asyncio.run(Msg91OtpProvider().send_sms("9623933527", "123456"))


def test_msg91_raises_on_http_error(monkeypatch):
    _msg91_settings(monkeypatch)
    _FakeClient.captured = {}
    _FakeClient.response = _FakeResp(401, {"type": "error"}, text="bad authkey")
    monkeypatch.setattr(mod.httpx, "AsyncClient", _FakeClient)
    with pytest.raises(RuntimeError):
        asyncio.run(Msg91OtpProvider().send_sms("9623933527", "123456"))


def test_msg91_raises_on_error_body_with_200(monkeypatch):
    _msg91_settings(monkeypatch)
    _FakeClient.captured = {}
    _FakeClient.response = _FakeResp(200, {"type": "error", "message": "template invalid"})
    monkeypatch.setattr(mod.httpx, "AsyncClient", _FakeClient)
    with pytest.raises(RuntimeError):
        asyncio.run(Msg91OtpProvider().send_sms("9623933527", "123456"))


def test_msg91_send_email_still_blocked():
    with pytest.raises(NotImplementedError):
        asyncio.run(Msg91OtpProvider().send_email("user@example.com", "123456"))


# ---- settings validation ---------------------------------------------------

def test_settings_reject_unknown_otp_provider():
    from pydantic import ValidationError
    from src.config import Settings, get_settings
    base = get_settings().model_dump()
    Settings.model_validate({**base, "otp_provider": "mock"})
    Settings.model_validate({**base, "otp_provider": "msg91"})
    with pytest.raises(ValidationError):
        Settings.model_validate({**base, "otp_provider": "MSG91"})
