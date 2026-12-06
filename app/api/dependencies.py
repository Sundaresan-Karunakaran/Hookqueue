from functools import lru_cache

from app.services.notifier import AdaptivePollingNotifier, QueueNotifier


@lru_cache
def _default_notifier() -> QueueNotifier:
    return AdaptivePollingNotifier()


def get_notifier() -> QueueNotifier:
    """FastAPI dependency returning the configured queue notifier."""
    return _default_notifier()
