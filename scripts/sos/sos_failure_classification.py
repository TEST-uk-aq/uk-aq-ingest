"""Narrow process-level classification for retry-exhausted UK-AIR SOS outages."""

import html
import logging
import re
from typing import Any, NoReturn, Optional
from urllib.parse import SplitResult, urljoin, urlsplit

import requests
from scripts.stations_daily.reference_source import (
    RETRY_HTTP_STATUSES,
    SourceUnavailable,
)


SOS_UPSTREAM_UNAVAILABLE_EXIT_CODE = 75
SOS_UPSTREAM_UNAVAILABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504})
PLACEHOLDER_STATION_REFS = {"9999999999"}
SOS_HTML_INSPECTION_LIMIT = 16384


class SosUpstreamUnavailableError(SourceUnavailable):
    """Backward-compatible SOS name for a typed external source failure."""

    def __init__(
        self, failure_class: str = "source_failure", attempts: int = 1,
        *, retryable: Optional[bool] = None,
    ) -> None:
        super().__init__(failure_class, attempts, retryable=retryable)


class SosUnsafeSourceDestinationError(RuntimeError):
    """Fatal local route or unsafe source redirect, never eligible for isolation."""


def response_diagnostics(response: requests.Response) -> str:
    """Bounded HTTP context; exclude header parameters, URLs and body text."""
    media_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
    if not media_type:
        media_type = "missing"
    elif len(media_type) > 100 or not re.fullmatch(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+", media_type):
        media_type = "invalid"
    return f"HTTP {response.status_code}; Content-Type={media_type}"


_ACCESS_CHALLENGE = re.compile(
    r"<form\b|<input\b|\b(?:authenticat\w*|(?:un)?authori[sz]\w*|"
    r"password|log[ _-]?in|sign[ _-]?in|sso|(?:access|permission)\s+(?:is\s+)?denied|"
    r"forbidden|denied|blocked|restricted|captcha|verification|401|403|"
    r"permission\s+(?:error|required)|"
    r"verify\s+(?:you|that)|checking\s+(?:your\s+)?browser|just\s+a\s+moment|"
    r"are\s+you\s+(?:a\s+)?(?:human|robot)|(?:bot|browser|security)\s+(?:check|challenge)|"
    r"turnstile|recaptcha|hcaptcha|"
    r"challenge(?:-platform)?|configuration\s+error|misconfigur\w*)\b",
    re.I,
)


def _source_url(
    url: str, *, allow_query: bool = False, relative_to: Optional[str] = None
) -> Optional[SplitResult]:
    """Reject ambiguous URL forms before comparing configured HTTPS origins."""
    if not url or len(url) > 4096 or not url.isascii() or re.search(r"[\s\\]", url):
        return None
    if "#" in url or (not allow_query and "?" in url):
        return None
    try:
        parts = urlsplit(url)
        if re.search(r"%|//|(?:^|/)\.{1,2}(?:/|$)", parts.path):
            return None
        if relative_to is not None:
            if parts.scheme and not parts.netloc:
                return None
            parts = urlsplit(urljoin(relative_to, url))
        port = parts.port if parts.port is not None else 443
        if parts.scheme != "https" or not parts.hostname or parts.username is not None:
            return None
        if not port or "%" in parts.netloc:
            return None
        host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
        if parts.netloc.lower() not in (host, f"{host}:{port}"):
            return None
    except ValueError:
        return None
    return parts


def _origin(parts: SplitResult) -> tuple:
    return parts.scheme, parts.hostname, parts.port if parts.port is not None else 443


def daily_source_failure(operation: str, reason: str, *, catalogue: bool = False) -> NoReturn:
    """Report only caller-supplied operation and fixed validation reasons."""
    logging.getLogger(__name__).warning(
        "SOS reference acquisition failed: operation=%s; reason=%s", operation, reason
    )
    raise SosUpstreamUnavailableError(
        "source_catalogue_invalid" if catalogue else "source_payload_invalid",
        1, retryable=False,
    )


def daily_reference_list(payload: Any, resource: str, *, scoped: bool = False,
                         station_count: int = 0) -> list:
    """Distinguish an actual collection from the legacy extractor's empty fallback."""
    operation = f"/{resource}; scoped={scoped}; stations={station_count}"
    if isinstance(payload, dict):
        payload = next(
            (payload[key] for key in (resource, "data") if isinstance(payload.get(key), list)),
            None,
        )
    if not isinstance(payload, list):
        daily_source_failure(operation, "expected_json_collection", catalogue=not scoped)
    if not payload and not scoped:
        daily_source_failure(operation, "empty_authoritative_collection", catalogue=True)
    if resource == "timeseries":
        for index, item in enumerate(payload):
            if not isinstance(item, dict):
                daily_source_failure(operation, f"non_object_member; index={index}")
            ref = item.get("id")
            if (
                isinstance(ref, bool) or not isinstance(ref, (str, int))
                or not ref or not str(ref).strip() or str(ref) != str(ref).strip()
                or len(str(ref)) > 512
                or re.search(r"[\x00-\x1f\x7f]", str(ref))
            ):
                daily_source_failure(operation, f"invalid_timeseries_id; index={index}")
            if item.get("label") is not None and not isinstance(item["label"], str):
                daily_source_failure(operation, f"invalid_timeseries_label; index={index}")
        if not payload:
            logging.getLogger(__name__).info("SOS reference acquisition: %s; rows=0", operation)
    return payload


def validate_daily_services(payload: Any, base_url: str) -> list:
    """Validate source service identities before SOS connector metadata is written."""
    if not isinstance(payload, list) or not payload:
        daily_source_failure("/services", "invalid_service_identity_or_shape", catalogue=True)
    base = _source_url(base_url)
    if base is None:
        raise ValueError("Unsafe UK-AIR SOS base URL")
    for index, service in enumerate(payload):
        if (
            not isinstance(service, dict)
            or service.get("id") is None
            or isinstance(service.get("id"), bool)
            or not isinstance(service.get("id"), (str, int))
            or not str(service.get("id")).strip()
            or len(str(service.get("id"))) > 256
            or re.search(r"[\s\x00-\x1f\x7f]", str(service.get("id")))
        ):
            daily_source_failure("/services", f"invalid_service_id; index={index}", catalogue=True)
        for field in ("label", "name", "serviceUrl", "url"):
            value = service.get(field)
            if value is not None and not isinstance(value, str):
                daily_source_failure("/services", f"invalid_service_field; field={field}; index={index}", catalogue=True)
        service_url = service.get("serviceUrl") or service.get("url")
        if service_url:
            target = _source_url(service_url)
            if target is None or _origin(target) != _origin(base):
                raise SosUnsafeSourceDestinationError("Unsafe UK-AIR SOS service URL")
    return payload


def validate_daily_stations(payload: Any) -> list:
    """Validate the station catalogue rows used for identity and mapping."""
    if not isinstance(payload, list) or not payload:
        daily_source_failure("/stations", "invalid_station_identity_or_shape", catalogue=True)
    for index, station in enumerate(payload):
        if not isinstance(station, dict):
            daily_source_failure("/stations", f"non_object_member; index={index}", catalogue=True)
        props = station.get("properties")
        if props is not None and not isinstance(props, dict):
            daily_source_failure("/stations", f"invalid_properties; index={index}", catalogue=True)
        station_ref = station.get("id")
        if station_ref is None and isinstance(props, dict):
            station_ref = props.get("id")
        if (
            station_ref is None or isinstance(station_ref, bool)
            or not isinstance(station_ref, (str, int))
            or not str(station_ref).strip()
            or len(str(station_ref)) > 512
            or re.search(r"[\s\x00-\x1f\x7f]", str(station_ref))
        ):
            daily_source_failure("/stations", f"invalid_station_id; index={index}", catalogue=True)
        for label in (station.get("label"), props.get("label") if isinstance(props, dict) else None):
            if label is not None and not isinstance(label, str):
                daily_source_failure("/stations", f"invalid_station_label; index={index}", catalogue=True)
        raw_service = station.get("service")
        if raw_service is None and isinstance(props, dict):
            raw_service = props.get("service")
        if isinstance(raw_service, dict):
            service_ref = raw_service.get("id")
            if service_ref is not None and (
                isinstance(service_ref, bool)
                or not isinstance(service_ref, (str, int))
                or not str(service_ref).strip()
                or re.search(r"[\s\x00-\x1f\x7f]", str(service_ref))
            ):
                daily_source_failure("/stations", f"invalid_station_service; index={index}", catalogue=True)
        elif raw_service is not None and (
            isinstance(raw_service, bool)
            or not isinstance(raw_service, (str, int))
            or not str(raw_service).strip()
            or re.search(r"[\s\x00-\x1f\x7f]", str(raw_service))
        ):
            daily_source_failure("/stations", f"invalid_station_service; index={index}", catalogue=True)
    return payload


def _eligible_response_route(
    response: requests.Response, base_url: str, request_url: str
) -> bool:
    base = _source_url(base_url)
    requested = _source_url(request_url)
    if base is None or requested is None or _origin(base) != _origin(requested):
        return False
    if not requested.path.startswith(base.path.rstrip("/") + "/"):
        return False
    history = response.history
    if len(history) > 2:
        return False
    chain = [*history, response]
    for index, item in enumerate(chain):
        actual = _source_url(item.url, allow_query=index == 0)
        if actual is None or _origin(actual) != _origin(base):
            return False
        if index == 0:
            if actual.path != requested.path:
                return False
        elif actual.path != "/maintenance/":
            return False
        if any(key in item.headers for key in (
            "WWW-Authenticate", "Proxy-Authenticate", "Refresh", "CF-Mitigated"
        )):
            return False
        if index < len(history):
            body = item.content
            if len(body) > SOS_HTML_INSPECTION_LIMIT:
                return False
            if _ACCESS_CHALLENGE.search(html.unescape(body.decode("utf-8", errors="replace"))):
                return False
        if _ACCESS_CHALLENGE.search(actual.path):
            return False
        if index < len(history):
            if item.status_code not in (301, 302, 303, 307, 308):
                return False
            location = item.headers.get("Location", "")
            # Only the provider's explicit maintenance destination is expected.
            target = _source_url(location, relative_to=item.url)
            if (target is None or _origin(target) != _origin(base)
                    or target.path != "/maintenance/"):
                return False
        elif "Location" in item.headers:
            return False
    return True


def daily_reference_get(
    session: requests.Session,
    url: str,
    *,
    base_url: str,
    params: Optional[dict] = None,
    timeout: int = 60,
) -> requests.Response:
    """Fetch one SOS reference resource without following an unvalidated redirect."""
    base = _source_url(base_url)
    requested_url = requests.Request("GET", url, params=params).prepare().url
    requested = _source_url(requested_url, allow_query=True)
    if base is None or requested is None or _origin(requested) != _origin(base):
        raise SosUnsafeSourceDestinationError("Unsafe UK-AIR SOS source destination")
    if not requested.path.startswith(base.path.rstrip("/") + "/"):
        raise SosUnsafeSourceDestinationError("Unexpected UK-AIR SOS source path")

    current_url = url
    current_params = params
    history = []
    for hop in range(3):
        response = session.get(
            current_url, params=current_params, timeout=timeout, allow_redirects=False
        )
        expected_url = requests.Request("GET", current_url, params=current_params).prepare().url
        actual_url = _source_url(response.url, allow_query=True)
        if response.history or actual_url is None or response.url != expected_url:
            response.close()
            raise SosUnsafeSourceDestinationError("Unexpected UK-AIR SOS response destination")
        if response.status_code == 407 or "Proxy-Authenticate" in response.headers:
            response.close()
            raise SosUnsafeSourceDestinationError("UK-AIR SOS proxy authentication failure")
        if "Refresh" in response.headers:
            response.close()
            raise SosUnsafeSourceDestinationError("UK-AIR SOS source response carries unsafe redirect metadata")
        if "CF-Mitigated" in response.headers or "WWW-Authenticate" in response.headers:
            response.close()
            raise SosUpstreamUnavailableError("provider_access_refused", 1, retryable=False)
        if response.status_code in (301, 302, 303, 307, 308):
            body = response.content
            if len(body) > SOS_HTML_INSPECTION_LIMIT:
                response.close()
                raise SosUnsafeSourceDestinationError("UK-AIR SOS redirect exceeds inspection limit")
            if _ACCESS_CHALLENGE.search(html.unescape(body.decode("utf-8", errors="replace"))):
                response.close()
                raise SosUpstreamUnavailableError("provider_access_refused", 1, retryable=False)
            location = response.headers.get("Location", "")
            target = _source_url(location, relative_to=response.url)
            if target is None or _origin(target) != _origin(base):
                response.close()
                raise SosUnsafeSourceDestinationError("Unsafe UK-AIR SOS redirect destination")
            if target.path != "/maintenance/":
                response.close()
                raise SosUnsafeSourceDestinationError("Unexpected UK-AIR SOS redirect destination")
            if hop == 2:
                response.close()
                raise SosUnsafeSourceDestinationError("Excessive UK-AIR SOS redirects")
            history.append(response)
            response.close()
            current_url = target.geturl()
            current_params = None
            continue
        response.history = history
        response.uk_aq_source_route_safe = True
        return response
    raise SosUnsafeSourceDestinationError("UK-AIR SOS request ended without a response")


def invalid_json_unavailability_reason(
    response: requests.Response, *, base_url: str, request_url: str
) -> Optional[str]:
    """Identify unusable SOS HTML after JSON decoding fails, not its root cause.

    Callers retain the permanent pre-write isolation gate and normal retries.
    Only bounded same-origin maintenance redirects are eligible.
    """
    if response.status_code != 200:
        return None
    if not _eligible_response_route(response, base_url, request_url):
        return None
    media_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
    if media_type not in ("", "application/json", "text/html", "application/xhtml+xml", "text/plain"):
        return None
    body = response.content
    if not body.strip():
        # Empty content does not establish that the source returned HTML.
        return None
    if len(body) > SOS_HTML_INSPECTION_LIMIT:
        return None
    text = body.decode("utf-8", errors="replace").lower()
    if not re.match(r"\s*(?:<!doctype\s+html(?:\s[^<>]*)?>|<html(?:\s[^<>]*)?>)", text):
        return None
    if _ACCESS_CHALLENGE.search(html.unescape(text)):
        return None
    if "<!--" in re.sub(r"<!--.*?-->", "", text, flags=re.S):
        return None
    return "unexpected_html_response"


def raise_for_retry_exhausted_transport(
    exc: requests.RequestException,
    request_label: str,
    attempts: int = 1,
) -> NoReturn:
    """Keep TLS/proxy/configuration failures fatal; type source transport failures."""
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        if isinstance(exc, (requests.exceptions.SSLError, requests.exceptions.ProxyError)):
            raise requests.RequestException(
                f"UK-AIR SOS request failed ({type(exc).__name__}): {request_label}"
            ) from None
        raise SosUpstreamUnavailableError(
            "upstream_timeout" if isinstance(exc, requests.Timeout) else "upstream_connection",
            attempts, retryable=attempts < 3,
        ) from None
    # Request exception messages can contain credential-bearing URLs.
    raise requests.RequestException(
        f"UK-AIR SOS request failed after retries ({type(exc).__name__}): {request_label}"
    ) from None


def raise_for_retry_exhausted_status(
    status_code: int, request_label: str, attempts: int = 1
) -> NoReturn:
    """Treat validated provider HTTP outcomes as source failures; retry only bounded statuses."""
    raise SosUpstreamUnavailableError(
        f"http_{status_code}", attempts,
        retryable=status_code in SOS_UPSTREAM_UNAVAILABLE_HTTP_STATUSES and attempts < 3,
    )
