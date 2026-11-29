"""Typed configuration loader for Agent Harness."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger("agent_harness.config")


def _load_dotenv_file(env_path: Path) -> None:
    """Minimal zero-dependency .env file loader (does not overwrite existing env vars)."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def _env_json_dict(name: str) -> dict[str, str]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    if not isinstance(data, dict):
        return {}
    return {str(key): str(value) for key, value in data.items() if value}


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return float(raw.strip())


@dataclass(frozen=True)
class OpenAICompatSettings:
    base_url: str = "https://api.openai.com/v1"
    api_key: str = ""
    model: str = "gpt-4o-mini"
    timeout_seconds: float = 60.0
    max_retries: int = 3
    extra_headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PostgresSettings:
    dsn: str = "postgresql://harness:harness@localhost:5432/agent_harness"
    app_dsn: str = ""
    min_pool_size: int = 2
    max_pool_size: int = 10
    command_timeout_seconds: float = 30.0


@dataclass(frozen=True)
class RuntimeSettings:
    max_steps: int = 12
    max_total_tokens: int = 32000
    max_output_tokens: int = 4096
    max_tool_calls_per_step: int = 32
    # 工具输出是不可信数据：默认包裹 <untrusted_data> 并注入固定 system 约定。
    wrap_tool_output: bool = True
    run_timeout_seconds: float = 180.0
    context_max_tokens: int = 16000
    tool_output_max_chars: int = 4000
    max_consecutive_repeats: int = 2
    # 同一会话串行执行：防止并发 run 覆盖 PII vault / 摘要等会话级状态。
    session_single_run: bool = True
    secret_key: str = ""
    vault_key_id: str = "v1"
    previous_secret_keys: dict[str, str] = field(default_factory=dict)
    kms_provider: str = "http"
    kms_url: str = ""
    kms_token: str = ""
    kms_aws_key_id: str = ""
    kms_aws_region: str = ""
    kms_timeout_seconds: float = 5.0
    enable_pii_redaction: bool = True
    enable_summary_compaction: bool = True
    require_approval_for_high_risk: bool = True
    approval_timeout_seconds: int = 3600
    approval_escalation_seconds: int = 0
    approval_approver_role: str = "approver"
    docker_tool_sandbox_enabled: bool = False


@dataclass(frozen=True)
class OTelSettings:
    enabled: bool = False
    service_name: str = "agent-harness"
    endpoint: str = "http://localhost:4318"
    sample_ratio: float = 1.0
    timeout_seconds: float = 5.0


@dataclass(frozen=True)
class JWTSettings:
    enabled: bool = False
    secret: str = ""
    algorithm: str = "HS256"
    issuer: str | None = None
    audience: str | None = None
    jwks_url: str = ""
    tenant_claim: str = "tenant_id"
    user_claim: str = "sub"
    roles_claim: str = "roles"
    admin_role: str = "admin"
    leeway_seconds: int = 30


@dataclass(frozen=True)
class HarnessSettings:
    env: str = "development"
    log_level: str = "INFO"
    host: str = "0.0.0.0"
    port: int = 8000
    api_key: str = ""
    auth_required: bool = False
    cors_origins: tuple[str, ...] = ()
    max_request_bytes: int = 1_000_000
    require_agent_spec: bool = False
    # Global AgentSpec catalog is platform-level, not tenant-level: only this
    # role (or the deployment-wide legacy API key) may publish/disable agents.
    platform_admin_role: str = "platform-admin"
    worker_enabled: bool = True
    worker_concurrency: int = 4
    worker_max_attempts: int = 5
    worker_poll_interval: float = 0.5
    worker_lease_seconds: int = 300
    worker_heartbeat_interval_seconds: float = 0.0
    maintenance_enabled: bool = True
    maintenance_interval_seconds: int = 60
    # 无 lease 的 RUNNING run（同步/SSE 进程崩溃或客户端断连）超过该时间判失败。
    stale_run_seconds: int = 900
    idempotency_ttl_seconds: int = 86400
    # 幂等记录已抢占但 run 尚未创建时，视为 in-progress 的宽限期；超过后可回收。
    idempotency_orphan_seconds: int = 60
    rate_limit_window_retention_seconds: int = 3600
    notification_webhook_url: str = ""
    notification_webhook_token: str = ""
    notification_timeout_seconds: float = 5.0
    plugins_enabled: bool = False
    provider: str = "openai_compat"
    storage_backend: str = "postgres"
    openai: OpenAICompatSettings = field(default_factory=OpenAICompatSettings)
    postgres: PostgresSettings = field(default_factory=PostgresSettings)
    runtime: RuntimeSettings = field(default_factory=RuntimeSettings)
    jwt: JWTSettings = field(default_factory=JWTSettings)
    otel: OTelSettings = field(default_factory=OTelSettings)

    def validate(self) -> None:
        """Fail fast on impossible values; warn about unsafe production defaults."""
        errors: list[str] = []
        if self.storage_backend not in {"postgres", "memory"}:
            errors.append(
                f"HARNESS_STORAGE_BACKEND must be postgres or memory, got {self.storage_backend!r}"
            )
        if self.provider not in {"openai_compat", "mock"}:
            errors.append(
                f"HARNESS_PROVIDER must be openai_compat or mock, got {self.provider!r}"
            )
        if self.runtime.kms_provider not in {"http", "aws"}:
            errors.append(
                f"HARNESS_KMS_PROVIDER must be http or aws, got {self.runtime.kms_provider!r}"
            )
        if self.postgres.min_pool_size < 1:
            errors.append("HARNESS_POSTGRES_MIN_POOL_SIZE must be >= 1")
        if self.postgres.max_pool_size < self.postgres.min_pool_size:
            errors.append("HARNESS_POSTGRES_MAX_POOL_SIZE must be >= min pool size")
        if self.postgres.command_timeout_seconds <= 0:
            errors.append("HARNESS_POSTGRES_COMMAND_TIMEOUT_SECONDS must be > 0")
        for name, value in (
            ("HARNESS_MAX_STEPS", self.runtime.max_steps),
            ("HARNESS_MAX_TOTAL_TOKENS", self.runtime.max_total_tokens),
            ("HARNESS_MAX_OUTPUT_TOKENS", self.runtime.max_output_tokens),
            ("HARNESS_MAX_TOOL_CALLS_PER_STEP", self.runtime.max_tool_calls_per_step),
            ("HARNESS_CONTEXT_MAX_TOKENS", self.runtime.context_max_tokens),
            ("HARNESS_TOOL_OUTPUT_MAX_CHARS", self.runtime.tool_output_max_chars),
            ("HARNESS_MAX_CONSECUTIVE_REPEATS", self.runtime.max_consecutive_repeats),
            ("HARNESS_WORKER_CONCURRENCY", self.worker_concurrency),
            ("HARNESS_WORKER_MAX_ATTEMPTS", self.worker_max_attempts),
            ("HARNESS_WORKER_LEASE_SECONDS", self.worker_lease_seconds),
        ):
            if value < 1:
                errors.append(f"{name} must be >= 1")
        if self.runtime.run_timeout_seconds <= 0:
            errors.append("HARNESS_RUN_TIMEOUT_SECONDS must be > 0")
        if self.runtime.approval_timeout_seconds < 0:
            errors.append("HARNESS_APPROVAL_TIMEOUT_SECONDS must be >= 0")
        if self.runtime.approval_escalation_seconds < 0:
            errors.append("HARNESS_APPROVAL_ESCALATION_SECONDS must be >= 0")
        if self.runtime.kms_timeout_seconds <= 0:
            errors.append("HARNESS_KMS_TIMEOUT_SECONDS must be > 0")
        if self.worker_poll_interval <= 0:
            errors.append("HARNESS_WORKER_POLL_INTERVAL must be > 0")
        if self.worker_heartbeat_interval_seconds < 0:
            errors.append("HARNESS_WORKER_HEARTBEAT_INTERVAL_SECONDS must be >= 0")
        if self.worker_heartbeat_interval_seconds >= self.worker_lease_seconds:
            errors.append(
                "HARNESS_WORKER_HEARTBEAT_INTERVAL_SECONDS must be below the lease"
            )
        if self.maintenance_interval_seconds < 1:
            errors.append("HARNESS_MAINTENANCE_INTERVAL_SECONDS must be >= 1")
        for name, value in (
            ("HARNESS_IDEMPOTENCY_TTL_SECONDS", self.idempotency_ttl_seconds),
            ("HARNESS_IDEMPOTENCY_ORPHAN_SECONDS", self.idempotency_orphan_seconds),
            ("HARNESS_STALE_RUN_SECONDS", self.stale_run_seconds),
            ("HARNESS_RATE_LIMIT_WINDOW_RETENTION_SECONDS", self.rate_limit_window_retention_seconds),
        ):
            if value < 0:
                errors.append(f"{name} must be >= 0")
        if self.max_request_bytes < 1:
            errors.append("HARNESS_MAX_REQUEST_BYTES must be >= 1")
        if self.openai.timeout_seconds <= 0:
            errors.append("HARNESS_OPENAI_TIMEOUT_SECONDS must be > 0")
        if (
            self.stale_run_seconds > 0
            and self.openai.timeout_seconds >= self.stale_run_seconds
        ):
            errors.append(
                "HARNESS_OPENAI_TIMEOUT_SECONDS must be less than "
                "HARNESS_STALE_RUN_SECONDS"
            )
        if self.openai.max_retries < 0:
            errors.append("HARNESS_OPENAI_MAX_RETRIES must be >= 0")
        if not 0.0 <= self.otel.sample_ratio <= 1.0:
            errors.append("HARNESS_OTEL_SAMPLE_RATIO must be between 0 and 1")
        if self.jwt.enabled and not (self.jwt.secret or self.jwt.jwks_url):
            errors.append(
                "HARNESS_JWT_ENABLED requires HARNESS_JWT_SECRET or HARNESS_JWT_JWKS_URL"
            )
        if (self.env or "").lower() == "production":
            if not (self.auth_required or self.api_key or self.jwt.enabled):
                errors.append(
                    "HARNESS_ENV=production requires HARNESS_AUTH_REQUIRED=true "
                    "or a configured API key/JWT"
                )
            if not (
                self.runtime.secret_key
                or self.runtime.kms_url
                or self.runtime.kms_aws_key_id
            ):
                errors.append(
                    "HARNESS_ENV=production requires HARNESS_SECRET_KEY or KMS "
                    "for PII vault encryption"
                )
        if errors:
            raise ValueError("Invalid harness configuration: " + "; ".join(errors))

        if (self.env or "").lower() == "production":
            if (
                not self.runtime.secret_key
                and not self.runtime.kms_url
                and not self.runtime.kms_aws_key_id
            ):
                logger.warning(
                    "HARNESS_ENV=production but PII vault encryption is disabled; "
                    "set HARNESS_SECRET_KEY or KMS"
                )
            if not self.postgres.app_dsn:
                logger.warning(
                    "HARNESS_ENV=production but HARNESS_POSTGRES_APP_DSN is empty; "
                    "RLS is bypassed by the owner connection"
                )


def configure_logging(level: str) -> None:
    """Apply HARNESS_LOG_LEVEL to the harness logger tree.

    Uvicorn configures its own loggers separately; this keeps application
    audit/info logs visible when running `harness serve`.
    """
    numeric = getattr(logging, (level or "INFO").upper(), logging.INFO)
    logging.basicConfig(
        level=numeric,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("agent_harness").setLevel(numeric)


def load_settings(dotenv_path: str | Path | None = ".env") -> HarnessSettings:
    """Load HarnessSettings from environment variables (and optional .env file)."""
    if dotenv_path is not None:
        _load_dotenv_file(Path(dotenv_path))

    settings = HarnessSettings(
        env=os.getenv("HARNESS_ENV", "development"),
        log_level=os.getenv("HARNESS_LOG_LEVEL", "INFO").upper(),
        host=os.getenv("HARNESS_HOST", "0.0.0.0"),
        port=_env_int("HARNESS_PORT", 8000),
        api_key=os.getenv("HARNESS_API_KEY", ""),
        auth_required=_env_bool("HARNESS_AUTH_REQUIRED", False),
        cors_origins=tuple(
            item.strip()
            for item in os.getenv("HARNESS_CORS_ORIGINS", "").split(",")
            if item.strip()
        ),
        max_request_bytes=_env_int("HARNESS_MAX_REQUEST_BYTES", 1_000_000),
        require_agent_spec=_env_bool("HARNESS_REQUIRE_AGENT_SPEC", False),
        platform_admin_role=os.getenv(
            "HARNESS_PLATFORM_ADMIN_ROLE", "platform-admin"
        ).strip()
        or "platform-admin",
        worker_enabled=_env_bool("HARNESS_WORKER_ENABLED", True),
        worker_concurrency=_env_int("HARNESS_WORKER_CONCURRENCY", 4),
        worker_max_attempts=_env_int("HARNESS_WORKER_MAX_ATTEMPTS", 5),
        worker_poll_interval=_env_float("HARNESS_WORKER_POLL_INTERVAL", 0.5),
        worker_lease_seconds=_env_int("HARNESS_WORKER_LEASE_SECONDS", 300),
        worker_heartbeat_interval_seconds=_env_float(
            "HARNESS_WORKER_HEARTBEAT_INTERVAL_SECONDS", 0.0
        ),
        maintenance_enabled=_env_bool("HARNESS_MAINTENANCE_ENABLED", True),
        maintenance_interval_seconds=_env_int("HARNESS_MAINTENANCE_INTERVAL_SECONDS", 60),
        stale_run_seconds=_env_int("HARNESS_STALE_RUN_SECONDS", 900),
        idempotency_ttl_seconds=_env_int("HARNESS_IDEMPOTENCY_TTL_SECONDS", 86400),
        idempotency_orphan_seconds=_env_int("HARNESS_IDEMPOTENCY_ORPHAN_SECONDS", 60),
        rate_limit_window_retention_seconds=_env_int(
            "HARNESS_RATE_LIMIT_WINDOW_RETENTION_SECONDS", 3600
        ),
        notification_webhook_url=os.getenv("HARNESS_NOTIFICATION_WEBHOOK_URL", ""),
        notification_webhook_token=os.getenv("HARNESS_NOTIFICATION_WEBHOOK_TOKEN", ""),
        notification_timeout_seconds=_env_float("HARNESS_NOTIFICATION_TIMEOUT_SECONDS", 5.0),
        plugins_enabled=_env_bool("HARNESS_PLUGINS_ENABLED", False),
        provider=os.getenv("HARNESS_PROVIDER", "openai_compat").strip().lower(),
        storage_backend=os.getenv("HARNESS_STORAGE_BACKEND", "postgres").strip().lower(),
        openai=OpenAICompatSettings(
            base_url=os.getenv("HARNESS_OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/"),
            api_key=os.getenv("HARNESS_OPENAI_API_KEY", ""),
            model=os.getenv("HARNESS_OPENAI_MODEL", "gpt-4o-mini"),
            timeout_seconds=_env_float("HARNESS_OPENAI_TIMEOUT_SECONDS", 60.0),
            max_retries=_env_int("HARNESS_OPENAI_MAX_RETRIES", 3),
        ),
        postgres=PostgresSettings(
            dsn=os.getenv(
                "HARNESS_POSTGRES_DSN",
                "postgresql://harness:harness@localhost:5432/agent_harness",
            ),
            app_dsn=os.getenv("HARNESS_POSTGRES_APP_DSN", ""),
            min_pool_size=_env_int("HARNESS_POSTGRES_MIN_POOL_SIZE", 2),
            max_pool_size=_env_int("HARNESS_POSTGRES_MAX_POOL_SIZE", 10),
            command_timeout_seconds=_env_float("HARNESS_POSTGRES_COMMAND_TIMEOUT_SECONDS", 30.0),
        ),
        runtime=RuntimeSettings(
            max_steps=_env_int("HARNESS_MAX_STEPS", 12),
            max_total_tokens=_env_int("HARNESS_MAX_TOTAL_TOKENS", 32000),
            max_output_tokens=_env_int("HARNESS_MAX_OUTPUT_TOKENS", 4096),
            max_tool_calls_per_step=_env_int("HARNESS_MAX_TOOL_CALLS_PER_STEP", 32),
            wrap_tool_output=_env_bool("HARNESS_WRAP_TOOL_OUTPUT", True),
            run_timeout_seconds=_env_float("HARNESS_RUN_TIMEOUT_SECONDS", 180.0),
            context_max_tokens=_env_int("HARNESS_CONTEXT_MAX_TOKENS", 16000),
            tool_output_max_chars=_env_int("HARNESS_TOOL_OUTPUT_MAX_CHARS", 4000),
            max_consecutive_repeats=_env_int("HARNESS_MAX_CONSECUTIVE_REPEATS", 2),
            session_single_run=_env_bool("HARNESS_SESSION_SINGLE_RUN", True),
            secret_key=os.getenv("HARNESS_SECRET_KEY", ""),
            vault_key_id=os.getenv("HARNESS_VAULT_KEY_ID", "v1"),
            previous_secret_keys=_env_json_dict("HARNESS_VAULT_PREVIOUS_KEYS"),
            kms_provider=os.getenv("HARNESS_KMS_PROVIDER", "http").strip().lower(),
            kms_url=os.getenv("HARNESS_KMS_URL", ""),
            kms_token=os.getenv("HARNESS_KMS_TOKEN", ""),
            kms_aws_key_id=os.getenv("HARNESS_KMS_AWS_KEY_ID", ""),
            kms_aws_region=os.getenv("HARNESS_KMS_AWS_REGION", ""),
            kms_timeout_seconds=_env_float("HARNESS_KMS_TIMEOUT_SECONDS", 5.0),
            enable_pii_redaction=_env_bool("HARNESS_ENABLE_PII_REDACTION", True),
            docker_tool_sandbox_enabled=_env_bool("HARNESS_DOCKER_TOOL_SANDBOX_ENABLED", False),
            enable_summary_compaction=_env_bool("HARNESS_ENABLE_SUMMARY_COMPACTION", True),
            require_approval_for_high_risk=_env_bool(
                "HARNESS_REQUIRE_APPROVAL_FOR_HIGH_RISK", True
            ),
            approval_timeout_seconds=_env_int("HARNESS_APPROVAL_TIMEOUT_SECONDS", 3600),
            approval_escalation_seconds=_env_int("HARNESS_APPROVAL_ESCALATION_SECONDS", 0),
            approval_approver_role=os.getenv("HARNESS_APPROVAL_APPROVER_ROLE", "approver"),
        ),
        jwt=JWTSettings(
            enabled=_env_bool("HARNESS_JWT_ENABLED", False),
            secret=os.getenv("HARNESS_JWT_SECRET", ""),
            algorithm=os.getenv("HARNESS_JWT_ALGORITHM", "HS256").upper(),
            issuer=os.getenv("HARNESS_JWT_ISSUER") or None,
            audience=os.getenv("HARNESS_JWT_AUDIENCE") or None,
            jwks_url=os.getenv("HARNESS_JWT_JWKS_URL", ""),
            tenant_claim=os.getenv("HARNESS_JWT_TENANT_CLAIM", "tenant_id"),
            user_claim=os.getenv("HARNESS_JWT_USER_CLAIM", "sub"),
            roles_claim=os.getenv("HARNESS_JWT_ROLES_CLAIM", "roles"),
            admin_role=os.getenv("HARNESS_JWT_ADMIN_ROLE", "admin"),
            leeway_seconds=_env_int("HARNESS_JWT_LEEWAY_SECONDS", 30),
        ),
        otel=OTelSettings(
            enabled=_env_bool("HARNESS_OTEL_ENABLED", False),
            service_name=os.getenv("HARNESS_OTEL_SERVICE_NAME", "agent-harness"),
            endpoint=os.getenv(
                "HARNESS_OTEL_EXPORTER_OTLP_ENDPOINT",
                os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
            ),
            sample_ratio=_env_float("HARNESS_OTEL_SAMPLE_RATIO", 1.0),
            timeout_seconds=_env_float("HARNESS_OTEL_TIMEOUT_SECONDS", 5.0),
        ),
    )
    settings.validate()
    return settings
