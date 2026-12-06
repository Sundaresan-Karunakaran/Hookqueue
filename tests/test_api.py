import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryStatus, Destination, Event, Source


async def test_health_and_crud_endpoints(api_client: httpx.AsyncClient) -> None:
    health = await api_client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok"}

    src = await api_client.post(
        "/api/sources",
        json={
            "name": "Shopify",
            "slug": "shopify",
            "signing_secret": "shh_secret",
        },
    )
    assert src.status_code == 201
    src_data = src.json()
    assert src_data["has_signing_secret"] is True
    assert "signing_secret" not in src_data

    dup = await api_client.post(
        "/api/sources",
        json={"name": "Shopify 2", "slug": "shopify"},
    )
    assert dup.status_code == 409

    dest = await api_client.post(
        "/api/destinations",
        json={
            "source_id": src_data["id"],
            "name": "Fulfillment",
            "url": "https://fulfillment.example.com/webhooks",
            "signing_secret": "dest_secret",
            "custom_headers": {"X-Env": "prod"},
            "rate_limit_per_second": 50,
        },
    )
    assert dest.status_code == 201
    dest_data = dest.json()
    assert dest_data["has_signing_secret"] is True
    assert "signing_secret" not in dest_data
    assert dest_data["rate_limit_per_second"] == 50

    patched = await api_client.patch(
        f"/api/destinations/{dest_data['id']}",
        json={"max_attempts": 8},
    )
    assert patched.status_code == 200
    assert patched.json()["max_attempts"] == 8


async def test_bulk_dlq_replay_and_listing_endpoints(
    api_client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    source = Source(name="Billing", slug="billing")
    db_session.add(source)
    await db_session.flush()

    dest = Destination(
        source_id=source.id, name="Ledger", url="https://ledger.local/hook"
    )
    db_session.add(dest)
    await db_session.flush()

    for idx in range(2):
        event = Event(source_id=source.id, event_type="charge.failed", payload={"i": idx})
        db_session.add(event)
        await db_session.flush()
        db_session.add(
            Delivery(
                event_id=event.id,
                destination_id=dest.id,
                status=DeliveryStatus.DEAD_LETTER.value,
                attempt_count=5,
                max_attempts=5,
            )
        )
    await db_session.commit()

    dlq_list = await api_client.get("/api/deliveries?status=dead_letter")
    assert dlq_list.status_code == 200
    assert len(dlq_list.json()) == 2

    bulk_replay = await api_client.post(f"/api/destinations/{dest.id}/replay-dlq")
    assert bulk_replay.status_code == 200
    assert bulk_replay.json()["replayed_count"] == 2

    pending_list = await api_client.get("/api/deliveries?status=pending")
    assert pending_list.status_code == 200
    assert len(pending_list.json()) == 2
