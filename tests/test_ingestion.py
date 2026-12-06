import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Delivery, Destination, Source
from app.security import sign_outbound_payload


async def test_ingest_fanout_and_idempotency(
    api_client: httpx.AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as db:
        source = Source(name="Stripe", slug="stripe")
        db.add(source)
        await db.flush()

        d1 = Destination(source_id=source.id, name="Billing", url="https://example.com/1")
        d2 = Destination(
            source_id=source.id,
            name="Analytics",
            url="https://example.com/2",
            is_paused=True,
        )
        d3 = Destination(
            source_id=source.id,
            name="Disabled",
            url="https://example.com/3",
            is_active=False,
        )
        db.add_all([d1, d2, d3])
        await db.commit()

    headers = {
        "X-Idempotency-Key": "evt_123",
        "X-Event-Type": "invoice.paid",
    }
    payload = {"id": "evt_123", "amount": 4200}

    first = await api_client.post("/ingest/stripe", json=payload, headers=headers)
    assert first.status_code == 202
    first_data = first.json()
    assert first_data["deduplicated"] is False
    assert first_data["deliveries_created"] == 2

    duplicate = await api_client.post("/ingest/stripe", json=payload, headers=headers)
    assert duplicate.status_code == 202
    dup_data = duplicate.json()
    assert dup_data["deduplicated"] is True
    assert dup_data["event_id"] == first_data["event_id"]
    assert dup_data["deliveries_created"] == 0

    async with db_session_factory() as db:
        deliveries = list((await db.scalars(select(Delivery))).all())
        assert len(deliveries) == 2


async def test_ingest_hmac_verification(
    api_client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    source = Source(
        name="Signed Source",
        slug="signed-hook",
        signing_secret="supersecret",
        signature_header="X-Webhook-Signature",
    )
    db_session.add(source)
    await db_session.commit()

    raw_body = b'{"hello":"world"}'

    missing = await api_client.post(
        "/ingest/signed-hook",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    assert missing.status_code == 401

    bad = await api_client.post(
        "/ingest/signed-hook",
        content=raw_body,
        headers={
            "Content-Type": "application/json",
            "X-Webhook-Signature": "t=1700000000,v1=invalid",
        },
    )
    assert bad.status_code == 401

    sig_headers = sign_outbound_payload("supersecret", raw_body)
    valid = await api_client.post(
        "/ingest/signed-hook",
        content=raw_body,
        headers={"Content-Type": "application/json", **sig_headers},
    )
    assert valid.status_code == 202
    assert valid.json()["deduplicated"] is False


async def test_ingest_error_cases(
    api_client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    missing = await api_client.post("/ingest/unknown", json={"a": 1})
    assert missing.status_code == 404

    inactive = Source(name="Inactive", slug="inactive", is_active=False)
    db_session.add(inactive)
    await db_session.commit()

    forbidden = await api_client.post("/ingest/inactive", json={"a": 1})
    assert forbidden.status_code == 403

    active = Source(name="Active", slug="active")
    db_session.add(active)
    await db_session.commit()

    bad_json = await api_client.post(
        "/ingest/active",
        content=b"{not-json",
        headers={"Content-Type": "application/json"},
    )
    assert bad_json.status_code == 400
