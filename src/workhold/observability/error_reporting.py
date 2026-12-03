"""Optional GlitchTip error reporting via official sentry_sdk (OPS-10).

DSN presence is the only enablement switch: unset, empty, or whitespace DSN
never calls ``sentry_sdk.init``. Init is once-per-process, leak-safe, and
fail-open on SDK errors.
"""

from __future__ import annotations

import logging
import sys
from typing import Any

import sentry_sdk
from sentry_sdk.integrations.logging import LoggingIntegration
from sentry_sdk.integrations.stdlib import StdlibIntegration

from workhold.settings import Secret

# Exact key match after lowercasing and turning "-" into "_", same as the
# sentry-sdk 2 EventScrubber. SDK 3 removed that scrubber.
_DENYLIST_KEYS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "api_key",
    "apikey",
    "auth",
    "credentials",
    "mysql_pwd",
    "privatekey",
    "private_key",
    "token",
    "session",
    "csrftoken",
    "sessionid",
    "x_csrftoken",
    "set_cookie",
    "cookie",
    "authorization",
    "proxy-authorization",
    "x_api_key",
    "aiohttp_session",
    "connect.sid",
    "csrf_token",
    "csrf",
    "_csrf",
    "_csrf_token",
    "PHPSESSID",
    "_session",
    "symfony",
    "user_session",
    "_xsrf",
    "XSRF-TOKEN",
    "x_forwarded_for",
    "x_real_ip",
    "ip_address",
    "remote_addr",
    "claim_token",
    "claim-token",
    "x-queue-claim-token",
    "payload",
    "payload_body",
    "task_payload",
    "event_payload",
    "sentry_dsn",
    "database_url",
    "bearer",
)

_FILTERED = "[Filtered]"

_EXTRA_DROP_KEYS: frozenset[str] = frozenset({"payload", "claim_token", "sentry_dsn"})

# Substring terms for SDK 3 header, cookie, and query scrubbing. The first
# five restore the old "do not send PII" defaults; the rest are workhold secrets.
_COLLECTION_TERMS: tuple[str, ...] = (
    "forwarded",
    "-ip",
    "remote-",
    "via",
    "-user",
    "claim_token",
    "claim-token",
    "x-queue-claim-token",
    "payload",
    "payload_body",
    "task_payload",
    "event_payload",
    "sentry_dsn",
    "database_url",
    "bearer",
)

def _normalize_key(key: str) -> str:
    return key.lower().replace("-", "_")


_DENYLIST: frozenset[str] = frozenset(_normalize_key(key) for key in _DENYLIST_KEYS)

_initialized = False


def _scrub(value: object) -> None:
    if isinstance(value, dict):
        for key, item in list(value.items()):
            if isinstance(key, str) and _normalize_key(key) in _DENYLIST:
                value[key] = _FILTERED
            else:
                _scrub(item)
    elif isinstance(value, list):
        for item in value:
            _scrub(item)


def _key_collection() -> dict[str, Any]:
    return {"mode": "denylist", "terms": list(_COLLECTION_TERMS)}


def _data_collection() -> dict[str, Any]:
    return {
        "user_info": False,
        "http_bodies": [],
        "graphql": {"document": False, "variables": False},
        "gen_ai": {"inputs": False, "outputs": False},
        "mcp": {"inputs": False, "outputs": False},
        "database_query_data": False,
        "queues": False,
        "stack_frame_variables": False,
        "http_headers": {"request": _key_collection()},
        "cookies": _key_collection(),
        "url_query_params": _key_collection(),
    }


def _before_send(event: dict[str, Any], hint: object) -> dict[str, Any] | None:
    event.pop("request", None)
    extras = event.get("extra")
    if isinstance(extras, dict):
        for key in _EXTRA_DROP_KEYS:
            extras.pop(key, None)
    _scrub(event)
    return event


def _before_breadcrumb(
    crumb: dict[str, Any],
    hint: object,
) -> dict[str, Any] | None:
    if crumb.get("type") == "http":
        return None
    return crumb


def reset_error_reporting_for_tests() -> None:
    """Clear init-once state and deactivate any test client without env auto-read."""
    global _initialized
    _initialized = False
    client = sentry_sdk.get_client()
    if sentry_sdk.is_initialized():
        close = getattr(client, "close", None)
        if callable(close):
            close(timeout=2)
    sentry_sdk.get_global_scope().set_client(None)


def maybe_init_error_reporting(
    *,
    dsn: Secret | None,
    environment: str,
    release: str,
    process_role: str,
    transport=None,
) -> bool:
    """Initialize sentry_sdk once when ``dsn`` is a non-empty secret; else no-op."""
    global _initialized

    if _initialized:
        return True

    if dsn is None:
        return False

    value = dsn.get_secret_value().strip()
    if not value:
        return False

    try:
        # SDK 3 collects more by default and no longer has EventScrubber.
        # data_collection keeps bodies, SQL, local variables, and user info off.
        # before_send still drops the request and redacts secret keys.
        sentry_sdk.init(
            dsn=value,
            environment=environment,
            release=release,
            debug=False,
            attach_stacktrace=False,
            max_request_body_size="never",
            traces_sample_rate=None,
            auto_session_tracking=False,
            auto_enabling_integrations=False,
            disabled_integrations=[StdlibIntegration],
            integrations=[
                LoggingIntegration(
                    level=None,
                    event_level=logging.ERROR,
                    breadcrumb_level=None,
                ),
            ],
            data_collection=_data_collection(),
            before_send=_before_send,
            before_breadcrumb=_before_breadcrumb,
            transport=transport,
        )
    except Exception:
        print("sentry: initialization failed", file=sys.stderr)
        return False

    _initialized = True
    sentry_sdk.set_tag("process_role", process_role)
    return True
