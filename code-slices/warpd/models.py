from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


TransferState = Literal[
    "ptw_granted",
    "ptw_queued",
    "initialized",
    "direct_pending",
    "uploading",
    "uploading_to_target",
    "uploading_to_relay",
    "uploaded",
    "queued_on_relay",
    "delivered_to_hub",
    "awaiting_target",
    "forwarding_to_target",
    "delivered_to_target",
    "completed",
    "failed_direct",
    "failed",
    "expired",
]
DeliveryIntent = Literal["send", "deliver"]
ProbeClassification = Literal[
    "observation_only",
    "reachable",
    "local_route_issue",
    "target_down",
    "inconsistent_visibility",
]


class ZoneConfig(BaseModel):
    path: str
    allow_extensions: list[str] = Field(default_factory=list)


class PeerConfig(BaseModel):
    label: str
    base_url: str
    zones_hint: list[str] = Field(default_factory=list)


class NodeConfig(BaseModel):
    id: str
    label: str
    wg_ip: str


class ServerConfig(BaseModel):
    bind_host: str
    bind_port: int
    public_base_url: str


class StorageConfig(BaseModel):
    root: str
    temp_dir: str
    state_dir: str
    log_dir: str
    max_file_size_mb: int = 1024
    ttl_hours: int = 24


class ClassifyConfig(BaseModel):
    default_zone: str
    by_extension: dict[str, str] = Field(default_factory=dict)


class TransferConfig(BaseModel):
    chunk_size_bytes: int = 8 * 1024 * 1024
    verify_sha256: bool = True
    allow_overwrite: bool = True
    journal_retention_days: int = 7


class HubConfig(BaseModel):
    max_concurrent_transfers: int = 2
    max_queue_depth: int = 10
    default_requested_lanes: int = 4
    max_lanes_per_transfer: int = 4
    disk_warn_threshold_percent: int = 80
    disk_hard_threshold_percent: int = 95
    queue_ttl_seconds: int = 30 * 60
    ptw_start_ttl_seconds: int = 5 * 60
    nudge_response_ttl_seconds: int = 2 * 60


class WatchdogConfig(BaseModel):
    enabled: bool = True
    local_health_interval_seconds: int = 300
    local_health_timeout_seconds: int = 5
    stall_after_failures: int = 2


class ProbeConfig(BaseModel):
    enabled: bool = True
    peer_timeout_seconds: int = 3
    witness_count: int = 1


class AuthConfig(BaseModel):
    mode: str = "none"
    bearer_token: str = ""


class AppConfig(BaseModel):
    node: NodeConfig
    server: ServerConfig
    storage: StorageConfig
    zones: dict[str, ZoneConfig]
    classify: ClassifyConfig
    peers: dict[str, PeerConfig] = Field(default_factory=dict)
    transfer: TransferConfig = Field(default_factory=TransferConfig)
    hub: HubConfig = Field(default_factory=HubConfig)
    watchdog: WatchdogConfig = Field(default_factory=WatchdogConfig)
    probe: ProbeConfig = Field(default_factory=ProbeConfig)
    auth: AuthConfig = Field(default_factory=AuthConfig)


class InitRequest(BaseModel):
    intent: DeliveryIntent = "send"
    sender: str
    target: str | None = None
    relay_peer: str | None = None
    ptw_transfer_id: str | None = None
    filename: str
    size_bytes: int
    sha256: str | None = None
    zone: str | None = None


class InitResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    node: str
    resolved_zone: str
    chunk_size_bytes: int
    granted_lanes: int = 1
    temp_path: str
    upload_url: str
    chunk_upload_url: str | None = None
    finalize_url: str
    status_url: str


class UploadResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    received_bytes: int
    next_offset: int


class FinalizeRequest(BaseModel):
    sha256: str | None = None
    overwrite: bool = True


class FinalizeResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    final_path: str
    sha256: str
    size_bytes: int


class StatusResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    intent: DeliveryIntent = "send"
    sender: str
    target: str
    relay_peer: str | None = None
    state: TransferState
    filename: str
    resolved_zone: str
    received_bytes: int
    size_bytes: int
    chunk_size_bytes: int = 8 * 1024 * 1024
    granted_lanes: int = 1
    completed_chunk_indexes: list[int] = Field(default_factory=list)
    target_received_bytes: int = 0
    downstream_transfer_id: str | None = None
    final_path: str | None = None
    delivered_to_hub_at: datetime | None = None
    delivered_to_target_at: datetime | None = None
    queue_expires_at: datetime | None = None
    retry_count: int = 0
    last_attempt_at: datetime | None = None
    error: str = ""


class QueueItem(BaseModel):
    transfer_id: str
    intent: DeliveryIntent = "deliver"
    sender: str
    target: str
    relay_peer: str | None = None
    state: TransferState
    filename: str
    resolved_zone: str
    size_bytes: int
    received_bytes: int
    target_received_bytes: int = 0
    downstream_transfer_id: str | None = None
    created_at: datetime
    delivered_to_hub_at: datetime | None = None
    queue_expires_at: datetime | None = None
    retry_count: int = 0
    last_attempt_at: datetime | None = None
    error: str = ""


class QueueResponse(BaseModel):
    ok: bool = True
    node: str
    items: list[QueueItem] = Field(default_factory=list)


class PtwChunkManifest(BaseModel):
    index: int
    sha256: str


class PtwRequest(BaseModel):
    sender: str
    target: str
    filename: str
    intent: DeliveryIntent = "deliver"
    total_size: int
    chunk_count: int
    chunk_size: int
    requested_lanes: int = 4
    chunks: list[PtwChunkManifest] = Field(default_factory=list)
    relay_peer: str | None = None
    zone: str | None = None
    sha256: str | None = None


class PtwResponse(BaseModel):
    ok: bool = True
    status: Literal["granted", "queued", "rejected"]
    transfer_id: str | None = None
    queue_position: int | None = None
    granted_lanes: int = 1
    resolved_zone: str | None = None
    ptw_expires_at: datetime | None = None
    retry_after: int | None = None
    max_size: int | None = None
    message: str = ""


class PtwListItem(BaseModel):
    transfer_id: str
    status: Literal["granted", "queued", "in_progress", "expired"]
    sender: str
    target: str
    filename: str
    size_bytes: int
    received_bytes: int = 0
    queue_position: int | None = None
    ptw_expires_at: datetime | None = None
    created_at: datetime
    started_at: datetime | None = None
    error: str = ""


class PtwListResponse(BaseModel):
    ok: bool = True
    node: str
    max_concurrent_transfers: int
    max_queue_depth: int
    active: int = 0
    queued: int = 0
    items: list[PtwListItem] = Field(default_factory=list)


class PtwStatusResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    status: Literal["granted", "queued", "in_progress", "expired"]
    sender: str
    target: str
    relay_peer: str | None = None
    filename: str
    resolved_zone: str
    size_bytes: int
    received_bytes: int = 0
    chunk_size_bytes: int
    chunk_count: int
    granted_lanes: int = 1
    chunks_received: list[int] = Field(default_factory=list)
    chunks_missing: list[int] = Field(default_factory=list)
    queue_position: int | None = None
    ptw_expires_at: datetime | None = None
    started_at: datetime | None = None
    error: str = ""


class ForwardResponse(BaseModel):
    ok: bool = True
    transfer_id: str
    state: TransferState
    target: str
    target_received_bytes: int = 0
    downstream_transfer_id: str | None = None
    final_path: str | None = None
    delivered_to_target_at: datetime | None = None
    retry_count: int = 0
    last_attempt_at: datetime | None = None
    error: str = ""


class ForwardItemResult(BaseModel):
    transfer_id: str
    state: TransferState
    target: str
    target_received_bytes: int = 0
    downstream_transfer_id: str | None = None
    retry_count: int = 0
    last_attempt_at: datetime | None = None
    error: str = ""


class ForwardPendingResponse(BaseModel):
    ok: bool = True
    node: str
    attempted: int = 0
    completed: int = 0
    failed: int = 0
    items: list[ForwardItemResult] = Field(default_factory=list)


class ProbeRequest(BaseModel):
    target: str
    requester: str | None = None
    requester_can_reach_target: bool | None = None


class ProbeResponse(BaseModel):
    ok: bool
    observer: str
    target: str
    latency_ms: int
    classification: ProbeClassification = "observation_only"
    requester: str | None = None
    requester_can_reach_target: bool | None = None
    target_http_status: int | None = None
    target_reported_ok: bool | None = None
    error: str = ""


class TransferRecord(BaseModel):
    transfer_id: str
    intent: DeliveryIntent = "send"
    sender: str
    target: str
    relay_peer: str | None = None
    filename: str
    resolved_zone: str
    state: TransferState
    size_bytes: int
    chunk_size_bytes: int = 8 * 1024 * 1024
    requested_lanes: int = 1
    granted_lanes: int = 1
    upload_mode: Literal["offset", "chunk_index"] = "offset"
    received_bytes: int = 0
    completed_chunk_indexes: list[int] = Field(default_factory=list)
    target_received_bytes: int = 0
    downstream_transfer_id: str | None = None
    expected_sha256: str | None = None
    computed_sha256: str | None = None
    temp_path: str
    final_path: str | None = None
    error: str = ""
    created_at: datetime
    ptw_expires_at: datetime | None = None
    upload_started_at: datetime | None = None
    permit_chunk_count: int | None = None
    permit_chunk_size: int | None = None
    permit_chunks: list[str] = Field(default_factory=list)
    delivered_to_hub_at: datetime | None = None
    delivered_to_target_at: datetime | None = None
    queue_expires_at: datetime | None = None
    retry_count: int = 0
    last_attempt_at: datetime | None = None
    completed_at: datetime | None = None
