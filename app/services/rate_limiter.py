from typing import Protocol


class RateLimiter(Protocol):
    """Per-destination outbound rate limiting interface.

    Phase 1 uses ``NoOpRateLimiter``.
    Phase 2 can plug in a ``RedisTokenBucketRateLimiter`` backed by
    ``Destination.rate_limit_per_second``.
    """

    async def check_allowance(
        self, destination_id: int, limit_per_second: int | None
    ) -> float:
        """Return 0.0 if delivery may proceed, or delay seconds to defer."""
        ...


class NoOpRateLimiter:
    """Default Phase 1 limiter that allows all deliveries immediately."""

    async def check_allowance(
        self, destination_id: int, limit_per_second: int | None
    ) -> float:
        return 0.0
