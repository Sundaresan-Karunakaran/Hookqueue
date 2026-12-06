import asyncio
from collections.abc import Sequence
from typing import Protocol


class QueueNotifier(Protocol):
    """Notification interface to wake idle workers when new deliveries arrive.

    Phase 1 uses ``AdaptivePollingNotifier`` (pure Postgres).
    Phase 2 can drop in a ``RedisPubSubNotifier`` (PUBLISH/SUBSCRIBE) without
    changing ingestion or worker queue logic.
    """

    async def notify_new_deliveries(self, destination_ids: Sequence[int]) -> None:
        """Signal that new deliveries are ready for processing."""
        ...

    async def wait_for_work(
        self, timeout_seconds: float, stop_event: asyncio.Event
    ) -> None:
        """Wait until new work may be available, timeout expires, or stop is set."""
        ...


class AdaptivePollingNotifier:
    """Pure-Postgres fallback notifier that sleeps briefly when the queue is idle."""

    async def notify_new_deliveries(self, destination_ids: Sequence[int]) -> None:
        return None

    async def wait_for_work(
        self, timeout_seconds: float, stop_event: asyncio.Event
    ) -> None:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=timeout_seconds)
        except TimeoutError:
            return
