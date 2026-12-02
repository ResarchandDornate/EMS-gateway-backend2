from functools import lru_cache

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "dev"
    database_url: str
    influx_url: str
    influx_token: str
    influx_org: str
    influx_bucket_raw: str
    influx_bucket_long: str
    influx_bucket_test: str = "telemetry_test"
    influx_bucket_3y: str = "telemetry_3y"
    s2_point_id_tag_enabled: bool = True   # Phase 2: additive S2 point_id tag on NEW writes
    influx_bucket_3y_retention_seconds: int = Field(default=94_608_000, gt=0)  # 1095 d (PROPOSED, not prod-approved)
    # Explicit Influx connect/write timeout (ms). Bounds every S2 write so a hung
    # connection fails fast and predictably instead of stalling the request. MUST stay
    # below the ingest lease (service.LEASE_TTL_SECONDS = 60 s) so a single write can
    # never outlive its lease and risk a lost-lease store. Default 20 s.
    influx_timeout_ms: int = Field(default=20_000, gt=0)
    # Forward-only, in-request recovery for S2 writes: on a TRANSIENT write failure, retry
    # the Influx write a bounded number of times WHILE the request still holds the payload
    # in memory, so a transient burst failure becomes a confirmed store instead of an
    # abandoned 'pending' row. Operates only on the live request path: it never scans or
    # mutates stored/pending ledger rows, so historical rows are untouched (no cutoff
    # needed). Set influx_write_retries=0 to disable. The budget caps total retry wall-clock
    # well under the 60 s lease and typical gateway HTTP timeout.
    influx_write_retries: int = Field(default=2, ge=0)       # extra attempts after the first
    # TOTAL operation deadline in ms, INCLUDING the first attempt (not just the retries). The
    # whole write-and-retry operation is hard-capped at this value; each attempt runs under
    # min(influx_timeout_ms, remaining-budget), so a single slow attempt is cancelled at the
    # deadline. Set influx_timeout_ms <= this (divided by expected attempts) for per-attempt
    # cuts to leave room for a retry. Must stay < the 60 s lease (validated below).
    influx_retry_budget_ms: int = Field(default=5_000, gt=0)
    redis_url: str
    jwt_secret: str

    # Per-gateway command role vocabulary. A gateway whose validator authorizes a
    # different role string than central's RBAC (super_admin/org_admin/site_operator)
    # gets a mapping, keyed by gateway UUID, from central role -> that gateway's role.
    # A gateway with no entry passes the central role through unchanged, so gateways
    # never affect one another. JSON env, e.g.
    #   {"<gateway-uuid>": {"org_admin": "admin", "site_operator": "admin"}}
    command_role_map: dict[str, dict[str, str]] = Field(default_factory=dict)

    # --- CORS (browser frontend). Bearer auth lives in the Authorization header, so
    # cookies/credentials are NOT needed: allow_credentials stays False and wildcard is
    # forbidden outside dev. Origins are comma-separated env strings, configured per env;
    # production domains are never hardcoded. Dev localhost origins are kept separate.
    cors_allowed_origins: str = ""      # staging/prod allowlist, comma-separated
    cors_dev_origins: str = ("http://localhost:3000,http://127.0.0.1:3000,"
                             "http://localhost:5173,http://127.0.0.1:5173")
    cors_allow_credentials: bool = False

    # 9b-ii-c live-ingestion gate (default OFF; record contract still PROVISIONAL)
    ingest_enabled: bool = False

    # --- Rate limiting (MECHANISM only; enforcement OFF by default). ---
    # NONE of the numbers below are approved operational policy; they are unset
    # placeholders pending gateway/ops confirmation. The limiter is a hard no-op
    # unless rate_limit_enabled=True AND a policy's capacity+refill are configured.
    rate_limit_enabled: bool = False          # master switch (default OFF)
    rate_limit_enforce: bool = False          # False => SHADOW (never blocks / no 429)
    rate_limit_redis_timeout_seconds: float = 0.05        # bounded per-check (fail-open)
    rate_limit_redis_connect_timeout_seconds: float = 0.25
    rate_limit_redis_socket_timeout_seconds: float = 0.25
    token_rate_capacity: int | None = None                # UNAPPROVED placeholder
    token_rate_refill_per_sec: float | None = None        # UNAPPROVED placeholder
    ingest_rate_capacity: int | None = None               # UNAPPROVED placeholder
    ingest_rate_refill_per_sec: float | None = None       # UNAPPROVED placeholder
    # Fallback-bucket MEMORY bounds (mechanism sizing, NOT a rate/burst/replay policy):
    rate_limit_local_fallback_max_keys: int = 10_000
    rate_limit_local_fallback_idle_seconds: float = 300.0

    # auth / OTP
    otp_provider: str = "mock"            # "mock" now; "msg91" once the account is live
    msg91_auth_key: str | None = None
    msg91_base_url: str | None = None     # confirm from MSG91 docs — do not guess
    msg91_sms_template_id: str | None = None
    msg91_sender_id: str | None = None
    msg91_email_from: str | None = None

    # --- OTP auth rate limiting (F1) + verification cap (F2). Inert by default. ---
    # Independent of the gateway rate_limit_* flags; NONE of these numbers are approved
    # operational policy. F1 is a hard no-op unless otp_rate_limit_enabled AND a policy
    # capacity+refill are set; F2 is inert unless otp_verify_cap is set.
    otp_rate_limit_enabled: bool = False       # master switch for OTP limiting (default OFF)
    otp_rate_limit_enforce: bool = False       # False => SHADOW (log only; never 429/lock)
    otp_request_ip_capacity: int | None = None
    otp_request_ip_refill_per_sec: float | None = None
    otp_request_user_capacity: int | None = None
    otp_request_user_refill_per_sec: float | None = None
    otp_verify_ip_capacity: int | None = None
    otp_verify_ip_refill_per_sec: float | None = None
    otp_verify_user_capacity: int | None = None
    otp_verify_user_refill_per_sec: float | None = None
    # --- Login (password) IP rate limiting (audit D-10). Mechanism only, inert by default:
    # shares the auth master switch otp_rate_limit_enabled / otp_rate_limit_enforce. NONE of
    # these are approved policy numbers - leave unset until a measured limit is chosen.
    login_ip_capacity: int | None = None
    login_ip_refill_per_sec: float | None = None
    # F2 cumulative verification cap (DB-backed; independent of Redis).
    otp_verify_cap: int | None = None                  # max verifies per user per window
    otp_verify_cap_window_seconds: int = 900           # rolling window (>= 3x the 5-min TTL)
    # F5 expired-challenge cleanup (on-write, per-user). Inert by default.
    otp_challenge_cleanup_enabled: bool = False        # default OFF -> no behavior change
    otp_challenge_retention_seconds: int = 86400       # must be >= otp_verify_cap_window_seconds

    @field_validator("otp_provider")
    @classmethod
    def _otp_provider_known(cls, v):
        allowed = {"mock", "msg91"}
        if v not in allowed:
            raise ValueError(f"otp_provider must be one of {sorted(allowed)}")
        return v

    @field_validator("influx_bucket_3y")
    @classmethod
    def _influx_bucket_3y_nonblank(cls, v: str) -> str:
        v = (v or "").strip()
        if not v:
            raise ValueError("influx_bucket_3y must not be blank")
        return v

    @field_validator("influx_timeout_ms")
    @classmethod
    def _influx_timeout_below_lease(cls, v: int) -> int:
        # Keep strictly below the 60 s ingest lease (service.LEASE_TTL_SECONDS) so a
        # single Influx write can never outlive its lease.
        if v >= 60_000:
            raise ValueError("influx_timeout_ms must be < 60000 (below the 60 s ingest lease)")
        return v

    @field_validator("influx_retry_budget_ms")
    @classmethod
    def _influx_retry_budget_below_lease(cls, v: int) -> int:
        # Total retry wall-clock must stay below the 60 s lease so retries cannot push a
        # single message's processing past its lease.
        if v >= 60_000:
            raise ValueError("influx_retry_budget_ms must be < 60000 (below the 60 s ingest lease)")
        return v

    @field_validator("token_rate_capacity", "ingest_rate_capacity")
    @classmethod
    def _rl_capacity_nonneg(cls, v):
        if v is not None and v < 0:
            raise ValueError("rate capacity must be >= 0 or null")
        return v

    @field_validator("token_rate_refill_per_sec", "ingest_rate_refill_per_sec")
    @classmethod
    def _rl_refill_nonneg(cls, v):
        if v is not None and v < 0:
            raise ValueError("rate refill must be >= 0 or null")
        return v

    @field_validator("rate_limit_redis_timeout_seconds",
                     "rate_limit_redis_connect_timeout_seconds",
                     "rate_limit_redis_socket_timeout_seconds")
    @classmethod
    def _rl_timeout_positive(cls, v):
        if v is None or v <= 0:
            raise ValueError("rate-limit timeout seconds must be > 0")
        return v

    @field_validator("rate_limit_local_fallback_max_keys")
    @classmethod
    def _rl_maxkeys_positive(cls, v):
        if v < 1:
            raise ValueError("rate_limit_local_fallback_max_keys must be >= 1")
        return v

    @field_validator("rate_limit_local_fallback_idle_seconds")
    @classmethod
    def _rl_idle_nonneg(cls, v):
        if v < 0:
            raise ValueError("rate_limit_local_fallback_idle_seconds must be >= 0")
        return v

    @field_validator("otp_request_ip_capacity", "otp_request_user_capacity",
                     "otp_verify_ip_capacity", "otp_verify_user_capacity", "login_ip_capacity")
    @classmethod
    def _otp_capacity_nonneg(cls, v):
        if v is not None and v < 0:
            raise ValueError("auth rate capacity must be >= 0 or null")
        return v

    @field_validator("otp_request_ip_refill_per_sec", "otp_request_user_refill_per_sec",
                     "otp_verify_ip_refill_per_sec", "otp_verify_user_refill_per_sec",
                     "login_ip_refill_per_sec")
    @classmethod
    def _otp_refill_nonneg(cls, v):
        if v is not None and v < 0:
            raise ValueError("auth rate refill must be >= 0 or null")
        return v

    @field_validator("otp_verify_cap")
    @classmethod
    def _otp_cap_positive(cls, v):
        if v is not None and v < 1:
            raise ValueError("otp_verify_cap must be >= 1 or null")
        return v

    @field_validator("otp_verify_cap_window_seconds")
    @classmethod
    def _otp_window_positive(cls, v):
        if v < 1:
            raise ValueError("otp_verify_cap_window_seconds must be >= 1")
        return v

    @field_validator("otp_challenge_retention_seconds")
    @classmethod
    def _otp_retention_positive(cls, v):
        if v < 1:
            raise ValueError("otp_challenge_retention_seconds must be >= 1")
        return v

    @model_validator(mode="after")
    def _otp_retention_covers_window(self):
        # cleanup must never delete rows still counted by the F2 window
        if self.otp_challenge_retention_seconds < self.otp_verify_cap_window_seconds:
            raise ValueError(
                "otp_challenge_retention_seconds must be >= otp_verify_cap_window_seconds")
        return self

    @model_validator(mode="after")
    def _cors_wildcard_guard(self):
        origins = _split_origins(self.cors_allowed_origins) + _split_origins(self.cors_dev_origins)
        if "*" in origins:
            if self.cors_allow_credentials:
                raise ValueError("CORS wildcard '*' cannot be combined with credentials")
            if self.env.lower() not in {"dev", "local", "test"}:
                raise ValueError("CORS wildcard '*' is not allowed outside dev")
        return self


def _split_origins(value: str) -> list[str]:
    return [x.strip() for x in (value or "").split(",") if x.strip()]


def resolve_cors_origins(settings: "Settings") -> list[str]:
    """Dev/local/test get the localhost dev origins (plus any extra allowlist); staging and
    production get ONLY the explicitly configured allowlist (no dev origins, no wildcard)."""
    allow = _split_origins(settings.cors_allowed_origins)
    if settings.env.lower() in {"dev", "local", "test"}:
        return list(dict.fromkeys(_split_origins(settings.cors_dev_origins) + allow))
    return allow


@lru_cache
def get_settings() -> Settings:
    return Settings()