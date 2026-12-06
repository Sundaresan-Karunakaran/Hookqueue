import hashlib
import hmac
import time


def _parse_timestamped_signature(header_value: str) -> tuple[int, list[str]] | None:
    """Parse `t=<unix_ts>,v1=<hex>[,v1=<hex>...]` header format."""
    timestamp: int | None = None
    signatures: list[str] = []

    for part in header_value.split(","):
        key, sep, value = part.strip().partition("=")
        if not sep:
            continue
        if key == "t":
            try:
                timestamp = int(value)
            except ValueError:
                return None
        elif key == "v1" and value:
            signatures.append(value)

    if timestamp is None or not signatures:
        return None
    return timestamp, signatures


def verify_inbound_signature(
    secret: str,
    raw_body: bytes,
    header_value: str | None,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> bool:
    """Verify an inbound HMAC-SHA256 webhook signature.

    Supports both:
    - Timestamped signatures: ``t=<unix_ts>,v1=<hex>`` over ``b"{ts}.{raw_body}"``
    - Raw signatures: ``sha256=<hex>`` or ``<hex>`` over ``raw_body``
    """
    if not header_value:
        return False

    secret_bytes = secret.encode("utf-8")

    parsed = _parse_timestamped_signature(header_value)
    if parsed is not None:
        timestamp, candidates = parsed
        current_ts = int(time.time()) if now is None else now
        if abs(current_ts - timestamp) > tolerance_seconds:
            return False

        signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
        expected = hmac.new(secret_bytes, signed_payload, hashlib.sha256).hexdigest()
        return any(hmac.compare_digest(expected, sig.lower()) for sig in candidates)

    candidate = header_value.strip()
    if candidate.lower().startswith("sha256="):
        candidate = candidate[7:]

    expected = hmac.new(secret_bytes, raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, candidate.lower())


def sign_outbound_payload(
    secret: str,
    body_bytes: bytes,
    timestamp: int | None = None,
) -> dict[str, str]:
    """Generate outbound HMAC-SHA256 signature headers for a webhook delivery."""
    ts = int(time.time()) if timestamp is None else timestamp
    signed_payload = f"{ts}.".encode("utf-8") + body_bytes
    digest = hmac.new(
        secret.encode("utf-8"), signed_payload, hashlib.sha256
    ).hexdigest()
    return {
        "X-Webhook-Timestamp": str(ts),
        "X-Webhook-Signature": f"t={ts},v1={digest}",
    }
