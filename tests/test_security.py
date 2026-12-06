import hashlib
import hmac

from app.security import sign_outbound_payload, verify_inbound_signature


def test_verify_timestamped_signature_roundtrip() -> None:
    secret = "whsec_test_secret"
    body = b'{"event":"invoice.paid"}'
    headers = sign_outbound_payload(secret=secret, body_bytes=body, timestamp=1_700_000_000)

    assert verify_inbound_signature(
        secret=secret,
        raw_body=body,
        header_value=headers["X-Webhook-Signature"],
        tolerance_seconds=300,
        now=1_700_000_100,
    )


def test_verify_timestamped_signature_rejects_expired() -> None:
    secret = "whsec_test_secret"
    body = b'{"event":"invoice.paid"}'
    headers = sign_outbound_payload(secret=secret, body_bytes=body, timestamp=1_700_000_000)

    assert not verify_inbound_signature(
        secret=secret,
        raw_body=body,
        header_value=headers["X-Webhook-Signature"],
        tolerance_seconds=300,
        now=1_700_001_000,
    )


def test_verify_raw_sha256_prefix_signature() -> None:
    secret = "github_secret"
    body = b'{"action":"opened"}'
    digest = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()

    assert verify_inbound_signature(secret, body, f"sha256={digest}")
    assert verify_inbound_signature(secret, body, digest)
    assert not verify_inbound_signature(secret, body, "sha256=deadbeef")
    assert not verify_inbound_signature(secret, body, None)
