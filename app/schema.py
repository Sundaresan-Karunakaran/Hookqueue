from datetime import datetime
from typing import Annotated, Any

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
)

from app.models import AttemptStatus, DeliveryStatus

SlugStr = Annotated[
    str,
    Field(min_length=1, max_length=100, pattern=r"^[a-z0-9][a-z0-9_-]*$"),
]


class SourceCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    slug: SlugStr
    signing_secret: str | None = Field(default=None, min_length=1, max_length=255)
    signature_header: str = Field(default="X-Webhook-Signature", min_length=1, max_length=100)
    is_active: bool = True


class SourceUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    signing_secret: str | None = Field(default=None, max_length=255)
    signature_header: str | None = Field(default=None, min_length=1, max_length=100)
    is_active: bool | None = None


class SourceRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    slug: str
    signing_secret: str | None = Field(default=None, exclude=True)
    signature_header: str
    is_active: bool
    created_at: datetime
    updated_at: datetime

    @computed_field
    @property
    def has_signing_secret(self) -> bool:
        return bool(self.signing_secret)


class DestinationCreate(BaseModel):
    source_id: int
    name: str = Field(min_length=1, max_length=100)
    url: AnyHttpUrl
    signing_secret: str | None = Field(default=None, min_length=1, max_length=255)
    custom_headers: dict[str, str] = Field(default_factory=dict)
    max_attempts: int = Field(default=5, ge=1, le=50)
    timeout_seconds: int = Field(default=10, ge=1, le=120)
    rate_limit_per_second: int | None = Field(default=None, ge=1, le=10000)
    is_active: bool = True
    is_paused: bool = False


class DestinationUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=100)
    url: AnyHttpUrl | None = None
    signing_secret: str | None = Field(default=None, max_length=255)
    custom_headers: dict[str, str] | None = None
    max_attempts: int | None = Field(default=None, ge=1, le=50)
    timeout_seconds: int | None = Field(default=None, ge=1, le=120)
    rate_limit_per_second: int | None = Field(default=None, ge=1, le=10000)
    is_active: bool | None = None
    is_paused: bool | None = None


class DestinationRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    source_id: int
    name: str
    url: str
    signing_secret: str | None = Field(default=None, exclude=True)
    custom_headers: dict[str, str]
    max_attempts: int
    timeout_seconds: int
    rate_limit_per_second: int | None
    is_active: bool
    is_paused: bool
    created_at: datetime
    updated_at: datetime

    @computed_field
    @property
    def has_signing_secret(self) -> bool:
        return bool(self.signing_secret)


class IngestResponse(BaseModel):
    event_id: int
    deduplicated: bool
    deliveries_created: int


class DeliveryAttemptRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    delivery_id: int
    attempt_number: int
    status: AttemptStatus
    response_status_code: int | None
    response_body: str | None
    error_message: str | None
    latency_ms: int
    attempted_at: datetime


class DeliveryRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_id: int
    destination_id: int
    status: DeliveryStatus
    attempt_count: int
    max_attempts: int
    next_attempt_at: datetime
    locked_until: datetime | None
    locked_by: str | None
    last_status_code: int | None
    last_error: str | None
    succeeded_at: datetime | None
    created_at: datetime
    updated_at: datetime


class DeliveryDetailRead(DeliveryRead):
    attempts: list[DeliveryAttemptRead] = []


class EventRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    source_id: int
    external_id: str | None
    event_type: str | None
    headers: dict[str, str]
    payload: Any
    received_at: datetime


class EventDetailRead(EventRead):
    deliveries: list[DeliveryRead] = []


class ReplayResponse(BaseModel):
    replayed_count: int
    delivery_id: int | None = None
