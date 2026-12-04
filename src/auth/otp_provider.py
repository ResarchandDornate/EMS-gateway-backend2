from abc import ABC, abstractmethod

import httpx

from src.config import get_settings


class OtpDeliveryProvider(ABC):
    @abstractmethod
    async def send_sms(self, mobile: str, code: str) -> None: ...
    @abstractmethod
    async def send_email(self, email: str, code: str) -> None: ...


class MockOtpProvider(OtpDeliveryProvider):
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, str]] = []

    async def send_sms(self, mobile: str, code: str) -> None:
        self.sent.append(("sms", mobile, code))

    async def send_email(self, email: str, code: str) -> None:
        self.sent.append(("email", email, code))


class Msg91OtpProvider(OtpDeliveryProvider):
    """MSG91 Flow API (v5). Sends the login OTP through the configured DLT template.
    Needs msg91_auth_key, msg91_base_url and msg91_sms_template_id set in the environment;
    the sender id lives in the DLT template, not the request."""

    async def send_sms(self, mobile: str, code: str) -> None:
        s = get_settings()
        if not (s.msg91_auth_key and s.msg91_base_url and s.msg91_sms_template_id):
            raise RuntimeError("MSG91 is not configured (auth key / base url / template id).")
        # MSG91 wants country-code + number; stored numbers are bare 10-digit India mobiles.
        digits = "".join(ch for ch in mobile if ch.isdigit())
        mobiles = digits if digits.startswith("91") and len(digits) > 10 else f"91{digits[-10:]}"
        payload = {
            "template_id": s.msg91_sms_template_id,
            "recipients": [{"mobiles": mobiles, "otp": code}],
        }
        headers = {
            "authkey": s.msg91_auth_key,
            "accept": "application/json",
            "content-type": "application/json",
        }
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.post(s.msg91_base_url, json=payload, headers=headers)
        ok = r.status_code < 400
        try:
            body = r.json()
            if isinstance(body, dict) and str(body.get("type", "")).lower() == "error":
                ok = False
        except Exception:
            pass
        if not ok:
            raise RuntimeError(f"MSG91 send failed ({r.status_code}): {r.text[:200]}")

    async def send_email(self, email: str, code: str) -> None:
        raise NotImplementedError("MSG91 email delivery is not configured (SMS OTP only).")


def get_otp_provider() -> OtpDeliveryProvider:
    if get_settings().otp_provider == "msg91":
        return Msg91OtpProvider()
    return MockOtpProvider()