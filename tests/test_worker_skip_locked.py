import asyncio
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import get_settings
from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Destination, Event, Source
from app.security import verify_inbound_signature
from app.services.queue import claim_deliveries, reap_stale_leases
from app.worker import WebhookWorker


async def _seed_deliveries(
    factory: async_sessionmaker[AsyncSession],
    count: int,
    max_attempts: int = 3,
    signing_secret: str | None = None,
) -> tuple[Source, Destination, list[int]]:
    async with factory() as db:
        source = Source(name="Test", slug="test-src")
        db.add(source)
        await db.flush()

        dest = Destination(
            source_id=source.id,
            name="Receiver",
            url="https://receiver.local/webhook",
            max_attempts=max_attempts,
            signing_secret=signing_secret,
        )
        db.add(dest)
        await db.flush()

        delivery_ids: list[int] = []
        for idx in range(count):
            event = Event(source_id=source.id, payload={"seq": idx})
            db.add(event)
            await db.flush()
            delivery = Delivery(
                event_id=event.id,
                destination_id=dest.id,
                status=DeliveryStatus.PENDING.value,
                max_attempts=max_attempts,
            )
            db.add(delivery)
            await db.flush()
            delivery_ids.append(delivery.id)

        await db.commit()
        return source, dest, delivery_ids


async def test_skip_locked_prevents_double_claiming(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _seed_deliveries(db_session_factory, count=10)

    # First verify active row-lock skipping while Session 1 holds an uncommitted FOR UPDATE lock
    async with db_session_factory() as s1, db_session_factory() as s2:
        stmt1 = (
            select(Delivery.id)
            .where(Delivery.status == DeliveryStatus.PENDING.value)
            .order_by(Delivery.id.asc())
            .limit(4)
            .with_for_update(of=Delivery, skip_locked=True)
        )
        locked_by_s1 = list((await s1.scalars(stmt1)).all())
        assert len(locked_by_s1) == 4

        claimed_by_s2 = await claim_deliveries(
            db=s2, worker_id="worker-2", batch_size=4, lease_seconds=60
        )
        s2_ids = {d.id for d in claimed_by_s2}
        assert len(s2_ids) == 4
        assert set(locked_by_s1).isdisjoint(s2_ids)
        await s1.rollback()

    # Then verify concurrent claim_deliveries calls return completely disjoint sets
    async with db_session_factory() as sa, db_session_factory() as sb:
        res_a, res_b = await asyncio.gather(
            claim_deliveries(sa, worker_id="worker-a", batch_size=3, lease_seconds=60),
            claim_deliveries(sb, worker_id="worker-b", batch_size=3, lease_seconds=60),
        )
        ids_a = {d.id for d in res_a}
        ids_b = {d.id for d in res_b}
        assert len(ids_a) == 3
        assert len(ids_b) == 3
        assert ids_a.isdisjoint(ids_b)


async def test_worker_delivers_with_outbound_signature_and_logs_attempt(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _, _, delivery_ids = await _seed_deliveries(
        db_session_factory, count=1, signing_secret="dest_secret"
    )
    captured_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        return httpx.Response(200, text="ok")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = WebhookWorker(
            session_factory=db_session_factory,
            http_client=client,
            worker_id="test-worker-1",
        )
        processed = await worker.run_once()

    assert processed == 1
    assert len(captured_requests) == 1
    req = captured_requests[0]
    assert verify_inbound_signature(
        secret="dest_secret",
        raw_body=req.content,
        header_value=req.headers.get("X-Webhook-Signature"),
    )

    async with db_session_factory() as db:
        delivery = await db.get(Delivery, delivery_ids[0])
        assert delivery is not None
        assert delivery.status == DeliveryStatus.SUCCEEDED.value
        assert delivery.attempt_count == 1
        assert delivery.last_status_code == 200
        assert delivery.succeeded_at is not None

        attempts = list(
            (
                await db.scalars(
                    select(DeliveryAttempt).where(
                        DeliveryAttempt.delivery_id == delivery.id
                    )
                )
            ).all()
        )
        assert len(attempts) == 1
        assert attempts[0].attempt_number == 1
        assert attempts[0].response_status_code == 200


async def test_retries_dlq_and_manual_replay(
    api_client: httpx.AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _, _, delivery_ids = await _seed_deliveries(
        db_session_factory, count=1, max_attempts=2
    )
    delivery_id = delivery_ids[0]
    responses = [
        httpx.Response(500, text="upstream error 1"),
        httpx.Response(502, text="upstream error 2"),
        httpx.Response(200, text="recovered"),
    ]

    def handler(_: httpx.Request) -> httpx.Response:
        return responses.pop(0)

    test_settings = get_settings().model_copy(
        update={
            "retry_base_delay_seconds": 1.0,
            "retry_max_delay_seconds": 10.0,
        }
    )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = WebhookWorker(
            session_factory=db_session_factory,
            settings=test_settings,
            http_client=client,
            worker_id="retry-worker",
        )

        # Attempt 1 -> 500 -> pending with future next_attempt_at
        assert await worker.run_once() == 1
        async with db_session_factory() as db:
            d = await db.get(Delivery, delivery_id)
            assert d is not None
            assert d.status == DeliveryStatus.PENDING.value
            assert d.attempt_count == 1
            assert d.next_attempt_at > datetime.now(UTC) - timedelta(seconds=1)
            # Fast-forward backoff window for attempt 2
            d.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
            await db.commit()

        # Attempt 2 -> 502 -> dead_letter
        assert await worker.run_once() == 1
        async with db_session_factory() as db:
            d = await db.get(Delivery, delivery_id)
            assert d is not None
            assert d.status == DeliveryStatus.DEAD_LETTER.value
            assert d.attempt_count == 2

        # Replay via API
        replay_resp = await api_client.post(f"/api/deliveries/{delivery_id}/replay")
        assert replay_resp.status_code == 200
        assert replay_resp.json()["replayed_count"] == 1

        # Attempt 3 -> 200 -> succeeded
        assert await worker.run_once() == 1

    detail = await api_client.get(f"/api/deliveries/{delivery_id}")
    assert detail.status_code == 200
    detail_json = detail.json()
    assert detail_json["status"] == "succeeded"
    assert [a["attempt_number"] for a in detail_json["attempts"]] == [1, 2, 3]
    assert [a["response_status_code"] for a in detail_json["attempts"]] == [500, 502, 200]


async def test_stale_lease_reaper_recovers_crashed_worker_job(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _, _, delivery_ids = await _seed_deliveries(
        db_session_factory, count=1, max_attempts=3
    )
    delivery_id = delivery_ids[0]

    async with db_session_factory() as db:
        delivery = await db.get(Delivery, delivery_id)
        assert delivery is not None
        delivery.status = DeliveryStatus.PROCESSING.value
        delivery.locked_by = "crashed-worker"
        delivery.locked_until = datetime.now(UTC) - timedelta(seconds=30)
        await db.commit()

    async with db_session_factory() as db:
        reaped = await reap_stale_leases(db, base_delay=1.0, max_delay=10.0)
        assert reaped == 1

    async with db_session_factory() as db:
        delivery = await db.get(Delivery, delivery_id)
        assert delivery is not None
        assert delivery.status == DeliveryStatus.PENDING.value
        assert delivery.attempt_count == 1
        assert delivery.locked_by is None
        assert delivery.locked_until is None
        assert delivery.last_error == "Worker lease expired before completion"


async def test_pause_buffers_deliveries_until_resumed(
    api_client: httpx.AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    src_resp = await api_client.post(
        "/api/sources", json={"name": "GitHub", "slug": "github"}
    )
    source_id = src_resp.json()["id"]
    dest_resp = await api_client.post(
        "/api/destinations",
        json={
            "source_id": source_id,
            "name": "CI",
            "url": "https://ci.local/hook",
        },
    )
    dest_id = dest_resp.json()["id"]

    await api_client.post(f"/api/destinations/{dest_id}/pause")
    ingest_resp = await api_client.post("/ingest/github", json={"ref": "main"})
    assert ingest_resp.status_code == 202
    assert ingest_resp.json()["deliveries_created"] == 1

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="ok")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        worker = WebhookWorker(session_factory=db_session_factory, http_client=client)
        assert await worker.run_once() == 0

        await api_client.post(f"/api/destinations/{dest_id}/resume")
        assert await worker.run_once() == 1
