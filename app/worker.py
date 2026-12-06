import asyncio
import json
import logging
import os
import signal
import socket
import time
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.database import AsyncSessionLocal, engine
from app.models import Delivery
from app.security import sign_outbound_payload
from app.services.notifier import AdaptivePollingNotifier, QueueNotifier
from app.services.queue import (
    DeliveryOutcome,
    claim_deliveries,
    complete_delivery_attempt,
    defer_rate_limited_delivery,
    parse_retry_after,
    reap_stale_leases,
)
from app.services.rate_limiter import NoOpRateLimiter, RateLimiter

logger = logging.getLogger("app.worker")


def _truncate(text: str | None, max_chars: int) -> str | None:
    if text is None:
        return None
    if len(text) <= max_chars:
        return text
    return text[:max_chars]


class WebhookWorker:
    """Async webhook delivery worker backed by PostgreSQL FOR UPDATE SKIP LOCKED."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        settings: Settings | None = None,
        http_client: httpx.AsyncClient | None = None,
        notifier: QueueNotifier | None = None,
        rate_limiter: RateLimiter | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.settings = settings or get_settings()
        self._owns_client = http_client is None
        self.http_client = http_client or httpx.AsyncClient(follow_redirects=False)
        self.notifier = notifier or AdaptivePollingNotifier()
        self.rate_limiter = rate_limiter or NoOpRateLimiter()
        self.worker_id = (
            worker_id
            or f"{self.settings.worker_id_prefix}-{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
        )
        self._semaphore = asyncio.Semaphore(self.settings.worker_concurrency)
        self.stop_event = asyncio.Event()

    async def close(self) -> None:
        if self._owns_client:
            await self.http_client.aclose()

    async def _send_http(self, delivery: Delivery) -> DeliveryOutcome:
        destination = delivery.destination
        event = delivery.event

        body_bytes = json.dumps(
            event.payload, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

        headers: dict[str, str] = {}
        if destination.custom_headers:
            for key, value in destination.custom_headers.items():
                headers[str(key)] = str(value)

        headers["Content-Type"] = "application/json"
        headers["X-Webhook-Event-Id"] = str(event.id)
        headers["X-Webhook-Delivery-Id"] = str(delivery.id)
        headers["X-Webhook-Attempt"] = str(delivery.attempt_count + 1)
        if event.event_type:
            headers["X-Webhook-Event-Type"] = event.event_type
        if destination.signing_secret:
            headers.update(
                sign_outbound_payload(destination.signing_secret, body_bytes)
            )

        started = time.monotonic()
        try:
            response = await self.http_client.post(
                destination.url,
                content=body_bytes,
                headers=headers,
                timeout=float(destination.timeout_seconds),
            )
            latency_ms = int((time.monotonic() - started) * 1000)
            succeeded = 200 <= response.status_code < 300
            retry_after = (
                parse_retry_after(response.headers.get("Retry-After"))
                if response.status_code in (429, 503)
                else None
            )
            error_msg = (
                None if succeeded else f"Destination returned HTTP {response.status_code}"
            )
            return DeliveryOutcome(
                succeeded=succeeded,
                status_code=response.status_code,
                response_body=_truncate(response.text, self.settings.max_response_body_chars),
                error_message=error_msg,
                latency_ms=latency_ms,
                retry_after_seconds=retry_after,
            )
        except httpx.HTTPError as exc:
            latency_ms = int((time.monotonic() - started) * 1000)
            return DeliveryOutcome(
                succeeded=False,
                status_code=None,
                response_body=None,
                error_message=f"{type(exc).__name__}: {exc}",
                latency_ms=latency_ms,
            )

    async def process_delivery(self, delivery: Delivery) -> None:
        async with self._semaphore:
            delay = await self.rate_limiter.check_allowance(
                delivery.destination_id, delivery.destination.rate_limit_per_second
            )
            if delay > 0:
                async with self.session_factory() as db:
                    await defer_rate_limited_delivery(
                        db=db,
                        delivery_id=delivery.id,
                        worker_id=self.worker_id,
                        delay_seconds=delay,
                    )
                return

            outcome = await self._send_http(delivery)

            async with self.session_factory() as db:
                await complete_delivery_attempt(
                    db=db,
                    delivery_id=delivery.id,
                    worker_id=self.worker_id,
                    outcome=outcome,
                    base_delay=self.settings.retry_base_delay_seconds,
                    max_delay=self.settings.retry_max_delay_seconds,
                )

    async def run_once(self) -> int:
        """Claim and execute up to one batch of pending deliveries."""
        async with self.session_factory() as db:
            claimed = await claim_deliveries(
                db=db,
                worker_id=self.worker_id,
                batch_size=self.settings.worker_batch_size,
                lease_seconds=self.settings.worker_lease_seconds,
            )
        if not claimed:
            return 0

        await asyncio.gather(*(self.process_delivery(item) for item in claimed))
        return len(claimed)

    async def _reap_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                async with self.session_factory() as db:
                    reaped = await reap_stale_leases(
                        db=db,
                        base_delay=self.settings.retry_base_delay_seconds,
                        max_delay=self.settings.retry_max_delay_seconds,
                    )
                if reaped:
                    logger.warning("Recovered %d stale processing leases", reaped)
            except Exception:
                logger.exception("Error while reaping stale leases")

            try:
                await asyncio.wait_for(
                    self.stop_event.wait(),
                    timeout=self.settings.reaper_interval_seconds,
                )
            except TimeoutError:
                continue

    async def run(self) -> None:
        """Continuously claim and deliver webhooks until stop_event is set."""
        logger.info("Starting webhook worker %s", self.worker_id)
        reaper_task = asyncio.create_task(self._reap_loop())
        try:
            while not self.stop_event.is_set():
                try:
                    processed = await self.run_once()
                except Exception:
                    logger.exception("Worker loop error; retrying shortly")
                    processed = 0

                if processed < self.settings.worker_batch_size:
                    await self.notifier.wait_for_work(
                        self.settings.worker_poll_interval_seconds,
                        self.stop_event,
                    )
        finally:
            self.stop_event.set()
            await reaper_task
            await self.close()
            logger.info("Stopped webhook worker %s", self.worker_id)


async def _run_cli() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    worker = WebhookWorker()
    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        worker.stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            pass

    try:
        await worker.run()
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(_run_cli())


if __name__ == "__main__":
    main()
