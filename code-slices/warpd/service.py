from __future__ import annotations

import hashlib
import json
import math
import shutil
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, Response

from .models import (
    AppConfig,
    FinalizeRequest,
    FinalizeResponse,
    ForwardItemResult,
    ForwardPendingResponse,
    ForwardResponse,
    InitRequest,
    InitResponse,
    PtwListItem,
    PtwListResponse,
    PtwRequest,
    PtwResponse,
    PtwStatusResponse,
    ProbeRequest,
    ProbeResponse,
    QueueItem,
    QueueResponse,
    StatusResponse,
    TransferRecord,
    UploadResponse,
)


class TransferStore:
    def __init__(self, config: AppConfig):
        self.config = config
        self.state_dir = Path(config.storage.state_dir)
        self.records: dict[str, TransferRecord] = {}
        self._ensure_dirs()

    def _ensure_dirs(self) -> None:
        Path(self.config.storage.root).mkdir(parents=True, exist_ok=True)
        Path(self.config.storage.temp_dir).mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        Path(self.config.storage.log_dir).mkdir(parents=True, exist_ok=True)
        for zone in self.config.zones.values():
            Path(zone.path).mkdir(parents=True, exist_ok=True)

    def create(self, record: TransferRecord) -> TransferRecord:
        self.records[record.transfer_id] = record
        self._persist(record)
        return record

    def get(self, transfer_id: str) -> TransferRecord | None:
        record = self.records.get(transfer_id)
        if record is not None:
            return record

        record_path = self.state_dir / f"{transfer_id}.json"
        if not record_path.exists():
            return None

        record = TransferRecord.model_validate_json(record_path.read_text())
        self.records[transfer_id] = record
        return record

    def save(self, record: TransferRecord) -> None:
        self.records[record.transfer_id] = record
        self._persist(record)

    def list_all(self) -> list[TransferRecord]:
        discovered: dict[str, TransferRecord] = {}
        for record_path in sorted(self.state_dir.glob("tr_*.json")):
            record = TransferRecord.model_validate_json(record_path.read_text())
            discovered[record.transfer_id] = record
        self.records.update(discovered)
        return list(discovered.values())

    def _persist(self, record: TransferRecord) -> None:
        record_path = self.state_dir / f"{record.transfer_id}.json"
        record_path.write_text(record.model_dump_json(indent=2))


def create_app(config: AppConfig) -> FastAPI:
    store = TransferStore(config)
    app = FastAPI(title="deltameshd", version="0.1.0")
    app.state.config = config
    app.state.store = store

    @app.get("/health")
    def health() -> dict[str, object]:
        root = Path(config.storage.root)
        temp_dir = Path(config.storage.temp_dir)
        writable = root.exists() and _is_writable(root)
        temp_writable = temp_dir.exists() and _is_writable(temp_dir)
        zones_ok = all(Path(zone.path).exists() and _is_writable(Path(zone.path)) for zone in config.zones.values())
        return {
            "ok": writable and temp_writable and zones_ok,
            "node": config.node.id,
            "writable": writable,
            "temp_writable": temp_writable,
            "zones_ok": zones_ok,
            "time": _now().isoformat(),
        }

    @app.get("/ready")
    def ready() -> dict[str, object]:
        classifier_loaded = bool(config.classify.default_zone)
        critical_error = ""
        if config.classify.default_zone not in config.zones:
            classifier_loaded = False
            critical_error = f"default zone '{config.classify.default_zone}' is undefined"

        return {
            "ok": classifier_loaded,
            "node": config.node.id,
            "config_loaded": True,
            "classifier_loaded": classifier_loaded,
            "critical_error": critical_error,
        }

    @app.post("/warp/ptw", response_model=PtwResponse)
    def warp_ptw(payload: PtwRequest, response: Response) -> PtwResponse:
        _refresh_ptw_queue(store, config)

        if payload.total_size <= 0:
            raise HTTPException(status_code=400, detail="total_size must be positive")
        if payload.chunk_size <= 0:
            raise HTTPException(status_code=400, detail="chunk_size must be positive")
        if payload.requested_lanes <= 0:
            raise HTTPException(status_code=400, detail="requested_lanes must be positive")
        expected_chunk_count = max(1, math.ceil(payload.total_size / payload.chunk_size))
        if payload.chunk_count != expected_chunk_count:
            raise HTTPException(
                status_code=400,
                detail=f"chunk_count mismatch: expected {expected_chunk_count}, got {payload.chunk_count}",
            )
        if payload.chunks and len(payload.chunks) != payload.chunk_count:
            raise HTTPException(status_code=400, detail="chunk manifest length does not match chunk_count")
        if payload.chunks:
            expected_indexes = list(range(payload.chunk_count))
            actual_indexes = [item.index for item in payload.chunks]
            if actual_indexes != expected_indexes:
                raise HTTPException(status_code=400, detail="chunk manifest indexes must be contiguous and ordered")

        max_size_bytes = config.storage.max_file_size_mb * 1024 * 1024
        if payload.total_size > max_size_bytes:
            response.status_code = 413
            return PtwResponse(
                status="rejected",
                max_size=max_size_bytes,
                message="file too large",
            )

        disk_used_percent = _disk_used_percent(Path(config.storage.root))
        if disk_used_percent >= config.hub.disk_hard_threshold_percent:
            response.status_code = 507
            return PtwResponse(
                status="rejected",
                retry_after=config.hub.ptw_start_ttl_seconds,
                message="insufficient storage on hub",
            )
        if disk_used_percent >= config.hub.disk_warn_threshold_percent:
            response.status_code = 429
            return PtwResponse(
                status="rejected",
                retry_after=config.hub.ptw_start_ttl_seconds,
                message="hub is under disk pressure",
            )

        resolved_zone = _resolve_zone(config, payload.filename, payload.zone)
        _validate_extension(config, resolved_zone, payload.filename)

        active_count = _active_ingest_count(store, config)
        queued_count = _queued_ptw_count(store)
        if active_count >= config.hub.max_concurrent_transfers and queued_count >= config.hub.max_queue_depth:
            response.status_code = 429
            return PtwResponse(
                status="rejected",
                retry_after=config.hub.ptw_start_ttl_seconds,
                message="ptw queue is full",
            )

        now = _now()
        granted_now = active_count < config.hub.max_concurrent_transfers
        granted_lanes = _granted_lanes_for_ptw(payload, config)
        upload_mode = _upload_mode_for_ptw(payload, granted_lanes, config)
        ptw_expires_at = now + timedelta(
            seconds=config.hub.ptw_start_ttl_seconds if granted_now else config.hub.queue_ttl_seconds
        )
        transfer_id = f"tr_{uuid4().hex[:12]}"
        record = TransferRecord(
            transfer_id=transfer_id,
            intent=payload.intent,
            sender=payload.sender,
            target=payload.target,
            relay_peer=payload.relay_peer or None,
            filename=Path(payload.filename).name,
            resolved_zone=resolved_zone,
            state="ptw_granted" if granted_now else "ptw_queued",
            size_bytes=payload.total_size,
            chunk_size_bytes=payload.chunk_size,
            requested_lanes=payload.requested_lanes,
            granted_lanes=granted_lanes,
            upload_mode=upload_mode,
            expected_sha256=payload.sha256,
            temp_path=str(Path(config.storage.temp_dir) / f"{transfer_id}.part"),
            created_at=now,
            ptw_expires_at=ptw_expires_at,
            permit_chunk_count=payload.chunk_count,
            permit_chunk_size=payload.chunk_size,
            permit_chunks=[item.sha256 for item in payload.chunks],
        )
        store.create(record)

        if granted_now:
            response.status_code = 201
            return PtwResponse(
                status="granted",
                transfer_id=transfer_id,
                granted_lanes=granted_lanes,
                resolved_zone=resolved_zone,
                ptw_expires_at=ptw_expires_at,
                message="PTW granted. Start upload.",
            )

        response.status_code = 202
        return PtwResponse(
            status="queued",
            transfer_id=transfer_id,
            queue_position=_ptw_queue_position(store, config, record.transfer_id),
            granted_lanes=granted_lanes,
            resolved_zone=resolved_zone,
            ptw_expires_at=ptw_expires_at,
            message="PTW queued. Wait for a slot.",
        )

    @app.get("/warp/ptw", response_model=PtwListResponse)
    def warp_ptw_list() -> PtwListResponse:
        _refresh_ptw_queue(store, config)
        items: list[PtwListItem] = []
        for record in sorted(store.list_all(), key=lambda item: item.created_at):
            if not _is_ptw_visible(record):
                continue
            items.append(
                PtwListItem(
                    transfer_id=record.transfer_id,
                    status=_ptw_status_label(record),
                    sender=record.sender,
                    target=record.target,
                    filename=record.filename,
                    size_bytes=record.size_bytes,
                    received_bytes=record.received_bytes,
                    queue_position=_ptw_queue_position(store, config, record.transfer_id),
                    ptw_expires_at=record.ptw_expires_at,
                    created_at=record.created_at,
                    started_at=record.upload_started_at,
                    error=record.error,
                )
            )
        return PtwListResponse(
            node=config.node.id,
            max_concurrent_transfers=config.hub.max_concurrent_transfers,
            max_queue_depth=config.hub.max_queue_depth,
            active=_active_ingest_count(store, config),
            queued=_queued_ptw_count(store),
            items=items,
        )

    @app.get("/warp/ptw/{transfer_id}/status", response_model=PtwStatusResponse)
    def warp_ptw_status(transfer_id: str) -> PtwStatusResponse:
        _refresh_ptw_queue(store, config)
        record = _require_record(store, transfer_id)
        if not _is_ptw_record(record):
            raise HTTPException(status_code=404, detail="unknown ptw")
        chunks_received, chunks_missing = _ptw_chunk_progress(record)
        return PtwStatusResponse(
            transfer_id=record.transfer_id,
            status=_ptw_status_label(record),
            sender=record.sender,
            target=record.target,
            relay_peer=record.relay_peer,
            filename=record.filename,
            resolved_zone=record.resolved_zone,
            size_bytes=record.size_bytes,
            received_bytes=record.received_bytes,
            chunk_size_bytes=record.chunk_size_bytes,
            chunk_count=record.permit_chunk_count or _default_chunk_count(record),
            granted_lanes=record.granted_lanes,
            chunks_received=chunks_received,
            chunks_missing=chunks_missing,
            queue_position=_ptw_queue_position(store, config, record.transfer_id),
            ptw_expires_at=record.ptw_expires_at,
            started_at=record.upload_started_at,
            error=record.error,
        )

    @app.post("/warp/init", response_model=InitResponse)
    def warp_init(payload: InitRequest) -> InitResponse:
        _refresh_ptw_queue(store, config)
        if payload.size_bytes <= 0:
            raise HTTPException(status_code=400, detail="size_bytes must be positive")

        if payload.size_bytes > config.storage.max_file_size_mb * 1024 * 1024:
            raise HTTPException(status_code=413, detail="file too large")

        if payload.ptw_transfer_id:
            record = _require_record(store, payload.ptw_transfer_id)
            _validate_ptw_consumption(record, payload, config)
            if record.state == "ptw_queued":
                raise HTTPException(status_code=409, detail="ptw is still queued")
            if record.state != "ptw_granted":
                raise HTTPException(status_code=409, detail=f"ptw is not startable from state '{record.state}'")
            record.state = _initial_state_for(record.target, record.relay_peer, config)
            record.upload_started_at = _now()
            record.ptw_expires_at = None
            if payload.sha256:
                record.expected_sha256 = payload.sha256
            store.save(record)
        else:
            resolved_zone = _resolve_zone(config, payload.filename, payload.zone)
            _validate_extension(config, resolved_zone, payload.filename)

            transfer_id = f"tr_{uuid4().hex[:12]}"
            temp_path = str(Path(config.storage.temp_dir) / f"{transfer_id}.part")
            target = payload.target or config.node.id
            relay_peer = payload.relay_peer or None
            record = TransferRecord(
                transfer_id=transfer_id,
                intent=payload.intent,
                sender=payload.sender,
                target=target,
                relay_peer=relay_peer,
                filename=Path(payload.filename).name,
                resolved_zone=resolved_zone,
                state=_initial_state_for(target, relay_peer, config),
                size_bytes=payload.size_bytes,
                chunk_size_bytes=config.transfer.chunk_size_bytes,
                expected_sha256=payload.sha256,
                temp_path=temp_path,
                created_at=_now(),
            )
            store.create(record)

        return InitResponse(
            transfer_id=record.transfer_id,
            node=config.node.id,
            resolved_zone=record.resolved_zone,
            chunk_size_bytes=record.chunk_size_bytes,
            granted_lanes=record.granted_lanes,
            temp_path=record.temp_path,
            upload_url=f"/warp/blob/{record.transfer_id}",
            chunk_upload_url=f"/warp/chunk/{record.transfer_id}" if record.upload_mode == "chunk_index" else None,
            finalize_url=f"/warp/finalize/{record.transfer_id}",
            status_url=f"/warp/status/{record.transfer_id}",
        )

    @app.put("/warp/blob/{transfer_id}", response_model=UploadResponse)
    async def warp_blob(transfer_id: str, request: Request) -> UploadResponse:
        record = _require_record(store, transfer_id)
        if record.state in {"completed", "delivered_to_target"}:
            raise HTTPException(status_code=409, detail="transfer already finalized")
        if record.upload_mode == "chunk_index":
            raise HTTPException(status_code=409, detail="transfer expects chunk-index upload")
        if record.state == "ptw_queued":
            raise HTTPException(status_code=409, detail="ptw is still queued")
        if record.state == "ptw_granted":
            record.state = _initial_state_for(record.target, record.relay_peer, config)
            record.upload_started_at = _now()
            record.ptw_expires_at = None
            store.save(record)

        offset = _resolve_upload_offset(request)
        if offset != record.received_bytes:
            raise HTTPException(status_code=409, detail=f"offset mismatch: expected {record.received_bytes}, got {offset}")

        record.state = _upload_state_for(record, config)
        store.save(record)

        body = await request.body()
        temp_path = Path(record.temp_path)
        temp_path.parent.mkdir(parents=True, exist_ok=True)
        if offset + len(body) > record.size_bytes:
            record.state = _failure_state_for(record)
            record.error = f"chunk exceeds expected size at offset {offset}"
            store.save(record)
            raise HTTPException(status_code=409, detail=record.error)
        if record.permit_chunks and config.transfer.verify_sha256:
            try:
                _validate_manifest_chunk(record, offset, body)
            except HTTPException as exc:
                detail = str(exc.detail)
                record.error = detail
                store.save(record)
                raise

        if offset == 0:
            temp_path.write_bytes(body)
        else:
            if not temp_path.exists():
                record.state = _failure_state_for(record)
                record.error = "resume requested but temp file is missing"
                store.save(record)
                raise HTTPException(status_code=409, detail=record.error)
            with temp_path.open("ab") as handle:
                handle.write(body)

        record.received_bytes = offset + len(body)
        record.error = ""
        if record.received_bytes == record.size_bytes:
            record.state = "uploaded"
        store.save(record)

        if _is_relay_record(record, config):
            try:
                _sync_available_bytes_to_target(store, config, record, temp_path)
            except Exception:
                # Best-effort overlap only. Ingest to B must still succeed even if C is down.
                pass

        return UploadResponse(
            transfer_id=transfer_id,
            received_bytes=record.received_bytes,
            next_offset=record.received_bytes,
        )

    @app.put("/warp/chunk/{transfer_id}", response_model=UploadResponse)
    async def warp_chunk(transfer_id: str, request: Request) -> UploadResponse:
        record = _require_record(store, transfer_id)
        if record.state in {"completed", "delivered_to_target"}:
            raise HTTPException(status_code=409, detail="transfer already finalized")
        if record.upload_mode != "chunk_index":
            raise HTTPException(status_code=409, detail="transfer expects offset upload")
        if record.state == "ptw_queued":
            raise HTTPException(status_code=409, detail="ptw is still queued")

        if record.state == "ptw_granted":
            record.state = _initial_state_for(record.target, record.relay_peer, config)
            record.upload_started_at = _now()
            record.ptw_expires_at = None
            store.save(record)

        chunk_index = _resolve_chunk_index(request)
        body = await request.body()
        chunk_size = max(1, record.permit_chunk_size or record.chunk_size_bytes)
        expected_count = record.permit_chunk_count or _default_chunk_count(record)
        if chunk_index < 0 or chunk_index >= expected_count:
            raise HTTPException(status_code=409, detail=f"unexpected chunk index {chunk_index}")
        expected_length = _expected_chunk_length(record, chunk_index)
        if len(body) != expected_length:
            raise HTTPException(
                status_code=409,
                detail=f"chunk length mismatch at index {chunk_index}: expected {expected_length}, got {len(body)}",
            )

        if record.permit_chunks and config.transfer.verify_sha256:
            try:
                _validate_chunk_index_digest(record, chunk_index, body)
            except HTTPException as exc:
                record.error = str(exc.detail)
                store.save(record)
                raise

        record.state = _upload_state_for(record, config)
        chunk_path = _chunk_file_path(record, chunk_index)
        chunk_path.parent.mkdir(parents=True, exist_ok=True)
        chunk_path.write_bytes(body)
        if chunk_index not in record.completed_chunk_indexes:
            record.completed_chunk_indexes.append(chunk_index)
            record.completed_chunk_indexes.sort()
        record.received_bytes = _chunk_received_bytes(record)
        record.error = ""
        if len(record.completed_chunk_indexes) == expected_count and record.received_bytes == record.size_bytes:
            record.state = "uploaded"
        store.save(record)

        return UploadResponse(
            transfer_id=transfer_id,
            received_bytes=record.received_bytes,
            next_offset=record.received_bytes,
        )

    @app.post("/warp/finalize/{transfer_id}", response_model=FinalizeResponse)
    def warp_finalize(transfer_id: str, payload: FinalizeRequest) -> FinalizeResponse:
        record = _require_record(store, transfer_id)
        if record.state in {"completed", "delivered_to_target"}:
            if record.final_path is None or record.computed_sha256 is None:
                raise HTTPException(status_code=409, detail="completed transfer has incomplete metadata")
            return FinalizeResponse(
                transfer_id=record.transfer_id,
                final_path=record.final_path,
                sha256=record.computed_sha256,
                size_bytes=record.size_bytes,
            )

        if record.state == "failed":
            raise HTTPException(status_code=409, detail=record.error or "transfer failed")

        if record.upload_mode == "chunk_index":
            _assemble_chunk_upload(record)

        temp_path = Path(record.temp_path)
        if not temp_path.exists():
            record.state = "failed"
            record.error = "temp file is missing"
            store.save(record)
            raise HTTPException(status_code=404, detail=record.error)

        if record.received_bytes != record.size_bytes:
            raise HTTPException(
                status_code=409,
                detail=f"upload incomplete: received {record.received_bytes} of {record.size_bytes} bytes",
            )

        computed_sha256 = _sha256(temp_path)
        expected_sha256 = payload.sha256 or record.expected_sha256
        if expected_sha256 and computed_sha256 != expected_sha256:
            record.state = "failed"
            record.error = "checksum mismatch"
            record.computed_sha256 = computed_sha256
            store.save(record)
            raise HTTPException(status_code=409, detail=record.error)

        zone_path = Path(config.zones[record.resolved_zone].path)
        final_path = zone_path / record.filename
        allow_overwrite = payload.overwrite and config.transfer.allow_overwrite
        if final_path.exists() and not allow_overwrite:
            raise HTTPException(status_code=409, detail="final file exists and overwrite is false")

        final_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path.replace(final_path)

        now = _now()
        relay_mode = _is_relay_record(record, config)
        if relay_mode:
            record.state = "awaiting_target"
            record.delivered_to_hub_at = now
            record.queue_expires_at = now + timedelta(hours=config.storage.ttl_hours)
        else:
            record.state = "delivered_to_target"
            record.delivered_to_target_at = now
            record.completed_at = now
        record.final_path = str(final_path)
        record.computed_sha256 = computed_sha256
        record.error = ""
        store.save(record)
        _refresh_ptw_queue(store, config)

        if relay_mode:
            try:
                _sync_available_bytes_to_target(store, config, record, final_path)
                if record.target_received_bytes == record.size_bytes:
                    _finalize_downstream_if_ready(store, config, record, final_path)
                    completed_now = _now()
                    record.state = "completed"
                    record.delivered_to_target_at = completed_now
                    record.completed_at = completed_now
                    record.error = ""
                    store.save(record)
            except Exception as exc:
                record.state = "awaiting_target"
                record.error = str(exc)
                store.save(record)
        _refresh_ptw_queue(store, config)

        return FinalizeResponse(
            transfer_id=record.transfer_id,
            final_path=record.final_path,
            sha256=computed_sha256,
            size_bytes=record.size_bytes,
        )

    @app.get("/warp/status/{transfer_id}", response_model=StatusResponse)
    def warp_status(transfer_id: str) -> StatusResponse:
        record = _require_record(store, transfer_id)
        _refresh_expiry(record, store)
        return StatusResponse(
            transfer_id=record.transfer_id,
            intent=record.intent,
            sender=record.sender,
            target=record.target,
            relay_peer=record.relay_peer,
            state=record.state,
            filename=record.filename,
            resolved_zone=record.resolved_zone,
            received_bytes=record.received_bytes,
            size_bytes=record.size_bytes,
            chunk_size_bytes=record.chunk_size_bytes,
            granted_lanes=record.granted_lanes,
            completed_chunk_indexes=record.completed_chunk_indexes,
            target_received_bytes=record.target_received_bytes,
            downstream_transfer_id=record.downstream_transfer_id,
            final_path=record.final_path,
            delivered_to_hub_at=record.delivered_to_hub_at,
            delivered_to_target_at=record.delivered_to_target_at,
            queue_expires_at=record.queue_expires_at,
            retry_count=record.retry_count,
            last_attempt_at=record.last_attempt_at,
            error=record.error,
        )

    @app.get("/warp/queue", response_model=QueueResponse)
    def warp_queue() -> QueueResponse:
        items: list[QueueItem] = []
        for record in sorted(store.list_all(), key=lambda item: item.created_at, reverse=True):
            _refresh_expiry(record, store)
            if not _is_queue_visible(record, config):
                continue
            items.append(
                QueueItem(
                    transfer_id=record.transfer_id,
                    intent=record.intent,
                    sender=record.sender,
                    target=record.target,
                    relay_peer=record.relay_peer,
                    state=record.state,
                    filename=record.filename,
                    resolved_zone=record.resolved_zone,
                    size_bytes=record.size_bytes,
                    received_bytes=record.received_bytes,
                    target_received_bytes=record.target_received_bytes,
                    downstream_transfer_id=record.downstream_transfer_id,
                    created_at=record.created_at,
                    delivered_to_hub_at=record.delivered_to_hub_at,
                    queue_expires_at=record.queue_expires_at,
                    retry_count=record.retry_count,
                    last_attempt_at=record.last_attempt_at,
                    error=record.error,
                )
            )
        return QueueResponse(node=config.node.id, items=items)

    @app.post("/warp/forward/{transfer_id}", response_model=ForwardResponse)
    def warp_forward(transfer_id: str) -> ForwardResponse:
        record = _require_record(store, transfer_id)
        try:
            record = _forward_record(store, config, record)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ForwardResponse(
            transfer_id=record.transfer_id,
            state=record.state,
            target=record.target,
            target_received_bytes=record.target_received_bytes,
            downstream_transfer_id=record.downstream_transfer_id,
            final_path=record.final_path,
            delivered_to_target_at=record.delivered_to_target_at,
            retry_count=record.retry_count,
            last_attempt_at=record.last_attempt_at,
            error=record.error,
        )

    @app.post("/warp/forward-pending", response_model=ForwardPendingResponse)
    def warp_forward_pending() -> ForwardPendingResponse:
        results: list[ForwardItemResult] = []
        completed = 0
        failed = 0
        attempted = 0
        for record in sorted(store.list_all(), key=lambda item: item.created_at):
            _refresh_expiry(record, store)
            if not _is_queue_visible(record, config):
                continue
            attempted += 1
            try:
                record = _forward_record(store, config, record)
            except RuntimeError as exc:
                record = _require_record(store, record.transfer_id)
                failed += 1
                results.append(
                    ForwardItemResult(
                        transfer_id=record.transfer_id,
                        state=record.state,
                        target=record.target,
                        target_received_bytes=record.target_received_bytes,
                        downstream_transfer_id=record.downstream_transfer_id,
                        retry_count=record.retry_count,
                        last_attempt_at=record.last_attempt_at,
                        error=str(exc),
                    )
                )
                continue
            if record.state == "completed":
                completed += 1
            results.append(
                ForwardItemResult(
                    transfer_id=record.transfer_id,
                    state=record.state,
                    target=record.target,
                    target_received_bytes=record.target_received_bytes,
                    downstream_transfer_id=record.downstream_transfer_id,
                    retry_count=record.retry_count,
                    last_attempt_at=record.last_attempt_at,
                    error=record.error,
                )
            )

        return ForwardPendingResponse(
            node=config.node.id,
            attempted=attempted,
            completed=completed,
            failed=failed,
            items=results,
        )

    @app.post("/probe", response_model=ProbeResponse)
    def probe(payload: ProbeRequest) -> ProbeResponse:
        url = _resolve_probe_target_url(config, payload.target)
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(url, timeout=config.probe.peer_timeout_seconds) as response:
                body = json.loads(response.read().decode("utf-8"))
                target_reported_ok = bool(body.get("ok", response.status == 200))
                ok = response.status == 200 and target_reported_ok
                latency_ms = int((time.perf_counter() - started) * 1000)
                error = ""
                if not ok:
                    error = str(body.get("critical_error") or body.get("error") or "target reported unhealthy")
                return ProbeResponse(
                    ok=ok,
                    observer=config.node.id,
                    target=payload.target,
                    requester=payload.requester,
                    requester_can_reach_target=payload.requester_can_reach_target,
                    latency_ms=latency_ms,
                    classification=_classify_probe(payload.requester_can_reach_target, ok),
                    target_http_status=response.status,
                    target_reported_ok=target_reported_ok,
                    error=error,
                )
        except urllib.error.HTTPError as exc:
            latency_ms = int((time.perf_counter() - started) * 1000)
            body = exc.read().decode("utf-8", errors="replace")
            return ProbeResponse(
                ok=False,
                observer=config.node.id,
                target=payload.target,
                requester=payload.requester,
                requester_can_reach_target=payload.requester_can_reach_target,
                latency_ms=latency_ms,
                classification=_classify_probe(payload.requester_can_reach_target, False),
                target_http_status=exc.code,
                error=f"http {exc.code}: {body}".strip(),
            )
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            latency_ms = int((time.perf_counter() - started) * 1000)
            return ProbeResponse(
                ok=False,
                observer=config.node.id,
                target=payload.target,
                requester=payload.requester,
                requester_can_reach_target=payload.requester_can_reach_target,
                latency_ms=latency_ms,
                classification=_classify_probe(payload.requester_can_reach_target, False),
                error=str(exc),
            )

    return app


def _require_record(store: TransferStore, transfer_id: str) -> TransferRecord:
    record = store.get(transfer_id)
    if record is None:
        raise HTTPException(status_code=404, detail="unknown transfer")
    return record


def _is_ptw_record(record: TransferRecord) -> bool:
    return (
        record.permit_chunk_count is not None
        or record.ptw_expires_at is not None
        or record.upload_started_at is not None
        or record.state in {"ptw_granted", "ptw_queued"}
    )


def _is_ptw_visible(record: TransferRecord) -> bool:
    if not _is_ptw_record(record):
        return False
    return record.state in {
        "ptw_granted",
        "ptw_queued",
        "initialized",
        "direct_pending",
        "queued_on_relay",
        "uploading",
        "uploading_to_target",
        "uploading_to_relay",
        "uploaded",
        "expired",
    }


def _ptw_status_label(record: TransferRecord) -> str:
    if record.state == "ptw_granted":
        return "granted"
    if record.state == "ptw_queued":
        return "queued"
    if record.state == "expired":
        return "expired"
    return "in_progress"


def _default_chunk_count(record: TransferRecord) -> int:
    return max(1, math.ceil(record.size_bytes / max(1, record.chunk_size_bytes)))


def _ptw_chunk_progress(record: TransferRecord) -> tuple[list[int], list[int]]:
    chunk_count = record.permit_chunk_count or _default_chunk_count(record)
    if record.completed_chunk_indexes:
        received = sorted(index for index in record.completed_chunk_indexes if 0 <= index < chunk_count)
        received_set = set(received)
        missing = [index for index in range(chunk_count) if index not in received_set]
        return received, missing
    chunk_size = max(1, record.chunk_size_bytes)
    completed_chunks = min(chunk_count, record.received_bytes // chunk_size)
    if record.received_bytes == record.size_bytes and record.received_bytes > 0:
        completed_chunks = chunk_count
    chunks_received = list(range(completed_chunks))
    chunks_missing = list(range(completed_chunks, chunk_count))
    return chunks_received, chunks_missing


def _active_ingest_count(store: TransferStore, config: AppConfig) -> int:
    active_states = {
        "ptw_granted",
        "initialized",
        "direct_pending",
        "queued_on_relay",
        "uploading",
        "uploading_to_target",
        "uploading_to_relay",
        "uploaded",
    }
    return sum(1 for record in store.list_all() if record.state in active_states)


def _queued_ptw_count(store: TransferStore) -> int:
    return sum(1 for record in store.list_all() if record.state == "ptw_queued")


def _ptw_queue_position(store: TransferStore, config: AppConfig, transfer_id: str) -> int | None:
    queued = [record for record in sorted(store.list_all(), key=lambda item: item.created_at) if record.state == "ptw_queued"]
    for index, record in enumerate(queued, start=1):
        if record.transfer_id == transfer_id:
            return _active_ingest_count(store, config) + index
    return None


def _refresh_ptw_queue(store: TransferStore, config: AppConfig) -> None:
    changed: list[TransferRecord] = []
    now = _now()
    records = sorted(store.list_all(), key=lambda item: item.created_at)
    for record in records:
        if record.state not in {"ptw_granted", "ptw_queued"}:
            continue
        if record.ptw_expires_at is None or now < record.ptw_expires_at:
            continue
        record.state = "expired"
        record.error = "ptw expired"
        changed.append(record)

    active_count = sum(
        1
        for record in records
        if record.state in {"ptw_granted", "initialized", "direct_pending", "queued_on_relay", "uploading", "uploading_to_target", "uploading_to_relay", "uploaded"}
    )
    for record in records:
        if active_count >= config.hub.max_concurrent_transfers:
            break
        if record.state != "ptw_queued":
            continue
        record.state = "ptw_granted"
        record.ptw_expires_at = now + timedelta(seconds=config.hub.ptw_start_ttl_seconds)
        record.error = ""
        active_count += 1
        changed.append(record)

    for record in changed:
        store.save(record)


def _validate_ptw_consumption(record: TransferRecord, payload: InitRequest, config: AppConfig) -> None:
    if record.state == "expired":
        raise HTTPException(status_code=409, detail=record.error or "ptw expired")
    if payload.sender != record.sender:
        raise HTTPException(status_code=409, detail="ptw sender mismatch")
    if (payload.target or config.node.id) != record.target:
        raise HTTPException(status_code=409, detail="ptw target mismatch")
    if (payload.relay_peer or None) != (record.relay_peer or None):
        raise HTTPException(status_code=409, detail="ptw relay mismatch")
    if Path(payload.filename).name != record.filename:
        raise HTTPException(status_code=409, detail="ptw filename mismatch")
    if payload.size_bytes != record.size_bytes:
        raise HTTPException(status_code=409, detail="ptw size mismatch")
    resolved_zone = _resolve_zone(config, payload.filename, payload.zone)
    if resolved_zone != record.resolved_zone:
        raise HTTPException(status_code=409, detail="ptw zone mismatch")


def _granted_lanes_for_ptw(payload: PtwRequest, config: AppConfig) -> int:
    if payload.target != config.node.id or payload.relay_peer:
        return 1
    return min(
        max(1, payload.requested_lanes),
        max(1, config.hub.max_lanes_per_transfer),
        max(1, payload.chunk_count),
    )


def _upload_mode_for_ptw(payload: PtwRequest, granted_lanes: int, config: AppConfig) -> str:
    if payload.target == config.node.id and not payload.relay_peer and granted_lanes > 1:
        return "chunk_index"
    return "offset"


def _resolve_chunk_index(request: Request) -> int:
    raw_index = request.query_params.get("index")
    if raw_index is None:
        raise HTTPException(status_code=400, detail="missing chunk index")
    try:
        chunk_index = int(raw_index)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid chunk index '{raw_index}'") from exc
    if chunk_index < 0:
        raise HTTPException(status_code=400, detail="chunk index must be non-negative")
    return chunk_index


def _chunk_dir(record: TransferRecord) -> Path:
    return Path(f"{record.temp_path}.chunks")


def _chunk_file_path(record: TransferRecord, chunk_index: int) -> Path:
    return _chunk_dir(record) / f"{chunk_index:08d}.part"


def _expected_chunk_length(record: TransferRecord, chunk_index: int) -> int:
    chunk_size = max(1, record.permit_chunk_size or record.chunk_size_bytes)
    chunk_count = record.permit_chunk_count or _default_chunk_count(record)
    if chunk_index < 0 or chunk_index >= chunk_count:
        raise HTTPException(status_code=409, detail=f"unexpected chunk index {chunk_index}")
    start = chunk_index * chunk_size
    return min(chunk_size, record.size_bytes - start)


def _validate_chunk_index_digest(record: TransferRecord, chunk_index: int, body: bytes) -> None:
    if chunk_index >= len(record.permit_chunks):
        raise HTTPException(status_code=409, detail=f"unexpected chunk index {chunk_index}")
    digest = hashlib.sha256(body).hexdigest()
    expected_digest = record.permit_chunks[chunk_index]
    if digest != expected_digest:
        raise HTTPException(
            status_code=400,
            detail=(
                f"chunk_integrity_failed index={chunk_index} "
                f"expected={expected_digest} received={digest}"
            ),
        )


def _chunk_received_bytes(record: TransferRecord) -> int:
    return sum(_expected_chunk_length(record, chunk_index) for chunk_index in record.completed_chunk_indexes)


def _assemble_chunk_upload(record: TransferRecord) -> None:
    chunk_count = record.permit_chunk_count or _default_chunk_count(record)
    if len(record.completed_chunk_indexes) != chunk_count:
        raise HTTPException(
            status_code=409,
            detail=f"upload incomplete: received {len(record.completed_chunk_indexes)} of {chunk_count} chunks",
        )

    temp_path = Path(record.temp_path)
    temp_path.parent.mkdir(parents=True, exist_ok=True)
    with temp_path.open("wb") as out_handle:
        for chunk_index in range(chunk_count):
            chunk_path = _chunk_file_path(record, chunk_index)
            if not chunk_path.exists():
                raise HTTPException(status_code=409, detail=f"missing chunk file at index {chunk_index}")
            with chunk_path.open("rb") as in_handle:
                for piece in iter(lambda: in_handle.read(1024 * 1024), b""):
                    out_handle.write(piece)


def _validate_manifest_chunk(record: TransferRecord, offset: int, body: bytes) -> None:
    chunk_size = max(1, record.permit_chunk_size or record.chunk_size_bytes)
    if offset % chunk_size != 0:
        raise HTTPException(status_code=409, detail="ptw chunk upload must be aligned to the manifest chunk size")
    chunk_index = offset // chunk_size
    if chunk_index >= len(record.permit_chunks):
        raise HTTPException(status_code=409, detail=f"unexpected chunk index {chunk_index}")
    expected_length = min(chunk_size, record.size_bytes - offset)
    if len(body) != expected_length:
        raise HTTPException(
            status_code=409,
            detail=f"chunk length mismatch at index {chunk_index}: expected {expected_length}, got {len(body)}",
        )
    digest = hashlib.sha256(body).hexdigest()
    expected_digest = record.permit_chunks[chunk_index]
    if digest != expected_digest:
        raise HTTPException(
            status_code=400,
            detail=(
                f"chunk_integrity_failed index={chunk_index} "
                f"expected={expected_digest} received={digest}"
            ),
        )


def _resolve_zone(config: AppConfig, filename: str, explicit_zone: str | None) -> str:
    if explicit_zone:
        if explicit_zone not in config.zones:
            raise HTTPException(status_code=409, detail=f"unsupported zone '{explicit_zone}'")
        return explicit_zone

    suffix = Path(filename).suffix.lower()
    zone = config.classify.by_extension.get(suffix, config.classify.default_zone)
    if zone not in config.zones:
        raise HTTPException(status_code=409, detail=f"classifier resolved unknown zone '{zone}'")
    return zone


def _resolve_probe_target_url(config: AppConfig, target: str) -> str:
    if target == config.node.id:
        return f"{config.server.public_base_url.rstrip('/')}/health"

    peer = config.peers.get(target)
    if peer is None:
        raise HTTPException(status_code=404, detail=f"unknown peer '{target}'")
    return f"{peer.base_url.rstrip('/')}/health"


def _resolve_upload_offset(request: Request) -> int:
    raw_offset = request.query_params.get("offset", "0")
    try:
        offset = int(raw_offset)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid offset '{raw_offset}'") from exc
    if offset < 0:
        raise HTTPException(status_code=400, detail="offset must be non-negative")
    return offset


def _resolve_peer_base_url(config: AppConfig, peer_id: str) -> str:
    if peer_id == config.node.id:
        return config.server.public_base_url.rstrip("/")
    peer = config.peers.get(peer_id)
    if peer is None:
        raise ValueError(f"unknown peer '{peer_id}'")
    return peer.base_url.rstrip("/")


def _is_relay_record(record: TransferRecord, config: AppConfig) -> bool:
    return bool(record.relay_peer) and record.relay_peer == config.node.id and record.target != config.node.id


def _initial_state_for(target: str, relay_peer: str | None, config: AppConfig) -> str:
    if relay_peer and relay_peer == config.node.id and target != config.node.id:
        return "queued_on_relay"
    if target == config.node.id and not relay_peer:
        return "direct_pending"
    return "initialized"


def _upload_state_for(record: TransferRecord, config: AppConfig) -> str:
    if _is_relay_record(record, config):
        return "uploading_to_relay"
    return "uploading_to_target"


def _failure_state_for(record: TransferRecord) -> str:
    if record.intent == "send" and not record.relay_peer:
        return "failed_direct"
    return "failed"


def _is_queue_visible(record: TransferRecord, config: AppConfig) -> bool:
    if not _is_relay_record(record, config):
        return False
    return record.state not in {"completed", "delivered_to_target", "failed", "expired"}


def _refresh_expiry(record: TransferRecord, store: TransferStore) -> None:
    if record.state in {"completed", "delivered_to_target", "expired"}:
        return
    if record.queue_expires_at is None:
        return
    if _now() >= record.queue_expires_at:
        record.state = "expired"
        record.error = "relay queue item expired"
        store.save(record)


def _forward_record(store: TransferStore, config: AppConfig, record: TransferRecord) -> TransferRecord:
    if not _is_relay_record(record, config):
        raise RuntimeError("transfer is not a relay-held job on this node")

    _refresh_expiry(record, store)

    if record.state == "completed" and record.delivered_to_target_at is not None:
        return record

    if record.state not in {"awaiting_target", "failed", "queued_on_relay"}:
        raise RuntimeError(f"cannot forward transfer in state '{record.state}'")

    payload_path = _source_payload_path(record)
    if not payload_path.exists() or not payload_path.is_file():
        record.state = "failed"
        record.error = "relay payload is missing"
        store.save(record)
        raise RuntimeError(record.error)

    record.state = "forwarding_to_target"
    record.retry_count += 1
    record.last_attempt_at = _now()
    record.error = ""
    store.save(record)

    try:
        _sync_available_bytes_to_target(store, config, record, payload_path)
        if record.received_bytes != record.size_bytes:
            record.state = "awaiting_target"
            store.save(record)
            return record
        _finalize_downstream_if_ready(store, config, record, payload_path)
    except Exception as exc:
        record.state = "awaiting_target"
        record.error = str(exc)
        store.save(record)
        raise RuntimeError(record.error) from exc

    now = _now()
    record.state = "completed"
    record.delivered_to_target_at = now
    record.completed_at = now
    record.error = ""
    store.save(record)
    _refresh_ptw_queue(store, config)
    return record


def _source_payload_path(record: TransferRecord) -> Path:
    temp_path = Path(record.temp_path)
    if temp_path.exists():
        return temp_path
    return Path(record.final_path or "")


def _ensure_downstream_transfer(store: TransferStore, config: AppConfig, record: TransferRecord, payload_path: Path) -> None:
    if record.downstream_transfer_id:
        return

    base_url = _resolve_peer_base_url(config, record.target)
    sha256_hex = record.expected_sha256 or record.computed_sha256
    if not sha256_hex and payload_path.exists() and record.received_bytes == record.size_bytes:
        sha256_hex = _sha256(payload_path)

    init_payload = {
        "intent": "deliver",
        "sender": record.sender,
        "target": record.target,
        "filename": record.filename,
        "size_bytes": record.size_bytes,
        "sha256": sha256_hex,
        "zone": record.resolved_zone,
    }
    init = _json_request(f"{base_url}/warp/init", init_payload, timeout=10)
    record.downstream_transfer_id = str(init["transfer_id"])
    store.save(record)


def _sync_available_bytes_to_target(store: TransferStore, config: AppConfig, record: TransferRecord, payload_path: Path) -> None:
    if not payload_path.exists():
        raise RuntimeError("relay payload is missing")

    _ensure_downstream_transfer(store, config, record, payload_path)

    base_url = _resolve_peer_base_url(config, record.target)
    available_bytes = min(record.received_bytes, payload_path.stat().st_size)
    chunk_size = record.chunk_size_bytes

    with payload_path.open("rb") as handle:
        while record.target_received_bytes < available_bytes:
            offset = record.target_received_bytes
            handle.seek(offset)
            chunk = handle.read(min(chunk_size, available_bytes - offset))
            if not chunk:
                break
            upload = _put_bytes(
                f"{base_url}/warp/blob/{record.downstream_transfer_id}?offset={offset}",
                chunk,
                record.filename,
                timeout=30,
            )
            record.target_received_bytes = int(upload.get("next_offset", upload.get("received_bytes", offset + len(chunk))))
            store.save(record)


def _finalize_downstream_if_ready(store: TransferStore, config: AppConfig, record: TransferRecord, payload_path: Path) -> None:
    if not record.downstream_transfer_id:
        raise RuntimeError("downstream transfer is not initialized")
    if record.received_bytes != record.size_bytes:
        raise RuntimeError("hub upload is incomplete")
    if record.target_received_bytes != record.size_bytes:
        raise RuntimeError("target upload is incomplete")

    base_url = _resolve_peer_base_url(config, record.target)
    sha256_hex = record.computed_sha256 or record.expected_sha256 or _sha256(payload_path)
    _json_request(
        f"{base_url}/warp/finalize/{record.downstream_transfer_id}",
        {"sha256": sha256_hex, "overwrite": True},
        timeout=10,
    )


def _json_request(url: str, payload: dict[str, object], timeout: int) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    return _read_json(request, timeout=timeout)


def _put_bytes(url: str, payload: bytes, filename: str, timeout: int) -> dict[str, object]:
    import mimetypes

    content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type": content_type,
            "Content-Length": str(len(payload)),
        },
        method="PUT",
    )
    return _read_json(request, timeout=timeout)


def _read_json(request: urllib.request.Request, timeout: int) -> dict[str, object]:
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{request.method} {request.full_url} failed: {exc.code} {body}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"{request.method} {request.full_url} failed: {exc}") from exc


def _classify_probe(requester_can_reach_target: bool | None, observer_can_reach_target: bool) -> str:
    if requester_can_reach_target is None:
        return "observation_only"
    if requester_can_reach_target and observer_can_reach_target:
        return "reachable"
    if not requester_can_reach_target and observer_can_reach_target:
        return "local_route_issue"
    if requester_can_reach_target and not observer_can_reach_target:
        return "inconsistent_visibility"
    return "target_down"


def _validate_extension(config: AppConfig, zone_name: str, filename: str) -> None:
    allowlist = config.zones[zone_name].allow_extensions
    if not allowlist:
        return

    suffix = Path(filename).suffix.lower()
    if suffix not in {ext.lower() for ext in allowlist}:
        raise HTTPException(status_code=409, detail=f"extension '{suffix}' is not allowed in zone '{zone_name}'")


def _disk_used_percent(path: Path) -> int:
    usage = shutil.disk_usage(path)
    if usage.total <= 0:
        return 100
    return int((usage.used / usage.total) * 100)


def _is_writable(path: Path) -> bool:
    import os

    return path.exists() and path.is_dir() and os.access(path, os.W_OK)


def _sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _now() -> datetime:
    return datetime.now(UTC)
