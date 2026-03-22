from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import mimetypes
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from warpd.config import load_config


class RequestFailure(RuntimeError):
    pass


class TransferProgress:
    def __init__(self, total_bytes: int, total_chunks: int, total_lanes: int):
        self.total_bytes = max(1, total_bytes)
        self.total_chunks = max(1, total_chunks)
        self.total_lanes = max(1, total_lanes)
        self.done_bytes = 0
        self.completed_chunks = 0
        self.started_at = time.monotonic()
        self._last_line_len = 0
        self._lock = threading.Lock()

    def advance(self, delta_bytes: int, delta_chunks: int = 0) -> None:
        with self._lock:
            self.done_bytes = min(self.total_bytes, self.done_bytes + max(0, delta_bytes))
            self.completed_chunks = min(self.total_chunks, self.completed_chunks + max(0, delta_chunks))
            self._render_locked()

    def sync(self, done_bytes: int, completed_chunks: int | None = None) -> None:
        with self._lock:
            self.done_bytes = min(self.total_bytes, max(0, done_bytes))
            if completed_chunks is not None:
                self.completed_chunks = min(self.total_chunks, max(0, completed_chunks))
            self._render_locked()

    def finish(self) -> None:
        with self._lock:
            already_complete = self.done_bytes >= self.total_bytes and self.completed_chunks >= self.total_chunks
            self.done_bytes = self.total_bytes
            self.completed_chunks = self.total_chunks
            if already_complete:
                sys.stderr.write("\n")
                sys.stderr.flush()
                return
            self._render_locked(final=True)

    def _render_locked(self, final: bool = False) -> None:
        elapsed = max(0.001, time.monotonic() - self.started_at)
        percent = (self.done_bytes / self.total_bytes) * 100.0
        speed = self.done_bytes / elapsed
        active_lanes = min(self.total_lanes, max(0, self.total_chunks - self.completed_chunks))
        line = (
            f"\r{percent:5.1f}%  "
            f"{_format_bytes(self.done_bytes)}/{_format_bytes(self.total_bytes)}  "
            f"{_format_bytes(int(speed))}/s  "
            f"{elapsed:5.1f}s  "
            f"lanes {active_lanes}/{self.total_lanes}"
        )
        padding = " " * max(0, self._last_line_len - len(line))
        sys.stderr.write(line + padding)
        if final:
            sys.stderr.write("\n")
        sys.stderr.flush()
        self._last_line_len = len(line)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="deltamesh",
        description="deltamesh - house transfer mesh CLI",
    )
    parser.add_argument("--config", required=True, help="Path to local node config")

    subparsers = parser.add_subparsers(dest="command", required=True)

    send_parser = subparsers.add_parser("send", help="Send file to peer")
    send_parser.add_argument("file", help="Local file path")
    send_parser.add_argument("target", help="Target peer or peer:zone")
    send_parser.add_argument("--lanes", type=int, default=None, help="Requested parallel lanes")

    deliver_parser = subparsers.add_parser("deliver", help="Deliver file using policy-aware intent")
    deliver_parser.add_argument("file", help="Local file path")
    deliver_parser.add_argument("target", help="Target peer or peer:zone")
    deliver_parser.add_argument("--lanes", type=int, default=None, help="Requested parallel lanes")

    health_parser = subparsers.add_parser("health", help="Check local or peer health")
    health_parser.add_argument("target", nargs="?", help="Optional peer id")

    probe_parser = subparsers.add_parser("probe", help="Ask one node to witness-probe another")
    probe_parser.add_argument("target", help="Target peer id")
    probe_parser.add_argument("--via", required=True, help="Observer peer id")

    subparsers.add_parser("peers", help="List configured peers")
    status_parser = subparsers.add_parser("status", help="Show transfer status from local node or peer")
    status_parser.add_argument("transfer_id", help="Transfer id such as tr_01HXYZ...")
    status_parser.add_argument("target", nargs="?", help="Optional peer id that owns the transfer record")
    queue_parser = subparsers.add_parser("queue", help="Show relay queue from local node or peer")
    queue_parser.add_argument("target", nargs="?", help="Optional peer id that owns the relay queue")
    forward_parser = subparsers.add_parser("forward", help="Forward a relay-held transfer from local node or peer")
    forward_parser.add_argument("--all", action="store_true", help="Forward all currently pending relay jobs")
    forward_parser.add_argument("transfer_id", nargs="?", help="Transfer id such as tr_01HXYZ...")
    forward_parser.add_argument("target", nargs="?", help="Optional peer id that currently holds the relay job")
    ptw_parser = subparsers.add_parser("ptw", help="Permit-to-work controls")
    ptw_subparsers = ptw_parser.add_subparsers(dest="ptw_command", required=True)
    ptw_request = ptw_subparsers.add_parser("request", help="Request a PTW for a file and target")
    ptw_request.add_argument("file", help="Local file path")
    ptw_request.add_argument("target", help="Target peer or peer:zone")
    ptw_request.add_argument("--intent", choices=["send", "deliver"], default="deliver", help="Delivery intent")
    ptw_request.add_argument("--lanes", type=int, default=None, help="Requested parallel lanes")
    ptw_list = ptw_subparsers.add_parser("list", help="List PTWs from local node or peer")
    ptw_list.add_argument("target", nargs="?", help="Optional peer id that owns the PTW records")
    ptw_inspect = ptw_subparsers.add_parser("inspect", help="Inspect one PTW record")
    ptw_inspect.add_argument("transfer_id", help="PTW transfer id")
    ptw_inspect.add_argument("target", nargs="?", help="Optional peer id that owns the PTW record")
    ptw_upload = ptw_subparsers.add_parser("upload", help="Consume a granted PTW and upload the file")
    ptw_upload.add_argument("transfer_id", help="PTW transfer id")
    ptw_upload.add_argument("file", help="Local file path")
    ptw_upload.add_argument("target", nargs="?", help="Optional peer id that owns the PTW record")
    recent_parser = subparsers.add_parser("recent", help="Show recent local transfers")
    recent_parser.add_argument("--limit", type=int, default=10, help="Number of transfers to show")

    args = parser.parse_args()
    config = load_config(args.config)

    if args.command == "send":
        send_file(config, Path(args.file), args.target, intent="send", lanes=args.lanes)
    elif args.command == "deliver":
        send_file(config, Path(args.file), args.target, intent="deliver", lanes=args.lanes)
    elif args.command == "health":
        show_health(config, args.target)
    elif args.command == "probe":
        show_probe(config, args.target, args.via)
    elif args.command == "peers":
        show_peers(config)
    elif args.command == "status":
        show_status(config, args.transfer_id, args.target)
    elif args.command == "queue":
        show_queue(config, args.target)
    elif args.command == "forward":
        target = args.target
        transfer_id = args.transfer_id
        if args.all and target is None and transfer_id is not None:
            target = transfer_id
            transfer_id = None
        forward_transfer(config, transfer_id, target, all_pending=args.all)
    elif args.command == "ptw":
        if args.ptw_command == "request":
            request_ptw_for_file(config, Path(args.file), args.target, args.intent, lanes=args.lanes)
        elif args.ptw_command == "list":
            show_ptw_list(config, args.target)
        elif args.ptw_command == "inspect":
            show_ptw_status(config, args.transfer_id, args.target)
        elif args.ptw_command == "upload":
            upload_with_existing_ptw(config, args.transfer_id, Path(args.file), args.target)
    elif args.command == "recent":
        show_recent(config, args.limit)


def send_file(config, file_path: Path, target_arg: str, intent: str, lanes: int | None = None) -> None:
    if not file_path.exists() or not file_path.is_file():
        raise SystemExit(f"file not found: {file_path}")

    peer_ref, zone = parse_target(target_arg)
    peer_id = resolve_peer_id(config, peer_ref)
    route_peer_id = _select_route_peer(config, peer_id, intent)
    if route_peer_id == config.node.id:
        base_url = config.server.public_base_url
    else:
        base_url = config.peers[route_peer_id].base_url

    if not base_url:
        raise SystemExit(f"unknown peer: {route_peer_id}")

    file_info = _hash_file_with_chunks(file_path, config.transfer.chunk_size_bytes)
    sha256_hex = file_info["sha256"]
    ptw = _request_ptw(config, file_path, base_url, peer_id, route_peer_id, zone, intent, file_info, lanes)
    if ptw.get("status") == "queued":
        print(f"ptw queued for {file_path.name} -> {peer_id}")
        print(f"transfer_id: {ptw['transfer_id']}")
        if ptw.get("queue_position") is not None:
            print(f"queue_position: {ptw['queue_position']}")
        if ptw.get("ptw_expires_at"):
            print(f"ptw_expires_at: {ptw['ptw_expires_at']}")
        return
    if ptw.get("status") != "granted":
        raise SystemExit(ptw.get("message") or "ptw was not granted")

    init, finalize = _upload_via_ptw(
        config,
        file_path,
        base_url,
        ptw["transfer_id"],
        peer_id,
        route_peer_id,
        zone,
        intent,
        sha256_hex,
    )
    transfer_id = init["transfer_id"]

    verb = "delivered" if intent == "deliver" else "sent"
    route_note = f" via {route_peer_id}" if route_peer_id != peer_id else ""
    print(f"{verb} {file_path.name} -> {peer_id}:{init['resolved_zone']}{route_note}")
    print(f"transfer_id: {transfer_id}")
    print(finalize["final_path"])


def show_health(config, target: str | None) -> None:
    url = health_url_for(config, target)
    try:
        with urllib.request.urlopen(url, timeout=config.watchdog.local_health_timeout_seconds) as response:
            print(response.read().decode("utf-8"))
    except urllib.error.URLError as exc:
        raise SystemExit(f"health request failed: {exc}") from exc


def show_probe(config, target: str, via: str) -> None:
    target_id = resolve_peer_id(config, target)
    observer_id = resolve_peer_id(config, via)
    if observer_id == config.node.id:
        raise SystemExit("--via must name a witness peer, not the local node")

    local_probe = probe_health(config, target_id)
    observer_base_url = config.peers[observer_id].base_url
    witness_payload = {
        "target": target_id,
        "requester": config.node.id,
        "requester_can_reach_target": local_probe["ok"],
    }
    witness = _json_request(f"{observer_base_url.rstrip('/')}/probe", witness_payload)

    print(
        f"local {config.node.id} -> {target_id}: "
        f"{_probe_status_word(bool(local_probe.get('ok')))}"
    )
    if local_probe.get("error"):
        print(f"  error: {local_probe['error']}")

    print(
        f"witness {observer_id} -> {target_id}: "
        f"{_probe_status_word(bool(witness.get('ok')))}"
    )
    if witness.get("error"):
        print(f"  error: {witness['error']}")

    print(f"classification: {witness['classification']}")


def show_peers(config) -> None:
    for peer_id, peer in config.peers.items():
        zones = ",".join(peer.zones_hint)
        print(f"{peer_id}\t{peer.label}\t{peer.base_url}\t{zones}")


def show_status(config, transfer_id: str, target: str | None) -> None:
    base_url = _base_url_for_target(config, target)
    payload = _read_json(urllib.request.Request(f"{base_url.rstrip('/')}/warp/status/{transfer_id}", method="GET"))
    print(json.dumps(payload, indent=2))


def show_queue(config, target: str | None) -> None:
    base_url = _base_url_for_target(config, target)
    payload = _read_json(urllib.request.Request(f"{base_url.rstrip('/')}/warp/queue", method="GET"))
    print(json.dumps(payload, indent=2))


def forward_transfer(config, transfer_id: str | None, target: str | None, all_pending: bool = False) -> None:
    base_url = _base_url_for_target(config, target)
    if all_pending:
        payload = _json_request(f"{base_url.rstrip('/')}/warp/forward-pending", {})
    else:
        if not transfer_id:
            raise SystemExit("transfer_id is required unless --all is used")
        payload = _json_request(f"{base_url.rstrip('/')}/warp/forward/{transfer_id}", {})
    print(json.dumps(payload, indent=2))


def request_ptw_for_file(config, file_path: Path, target_arg: str, intent: str, lanes: int | None = None) -> None:
    if not file_path.exists() or not file_path.is_file():
        raise SystemExit(f"file not found: {file_path}")
    peer_ref, zone = parse_target(target_arg)
    peer_id = resolve_peer_id(config, peer_ref)
    route_peer_id = _select_route_peer(config, peer_id, intent)
    base_url = _base_url_for_target(config, None if route_peer_id == config.node.id else route_peer_id)
    file_info = _hash_file_with_chunks(file_path, config.transfer.chunk_size_bytes)
    payload = _request_ptw(config, file_path, base_url, peer_id, route_peer_id, zone, intent, file_info, lanes)
    print(json.dumps(payload, indent=2))


def show_ptw_list(config, target: str | None) -> None:
    base_url = _base_url_for_target(config, target)
    payload = _read_json(urllib.request.Request(f"{base_url.rstrip('/')}/warp/ptw", method="GET"))
    print(json.dumps(payload, indent=2))


def show_ptw_status(config, transfer_id: str, target: str | None) -> None:
    base_url = _base_url_for_target(config, target)
    payload = _read_json(urllib.request.Request(f"{base_url.rstrip('/')}/warp/ptw/{transfer_id}/status", method="GET"))
    print(json.dumps(payload, indent=2))


def upload_with_existing_ptw(config, transfer_id: str, file_path: Path, target: str | None) -> None:
    if not file_path.exists() or not file_path.is_file():
        raise SystemExit(f"file not found: {file_path}")
    base_url = _base_url_for_target(config, target)
    ptw_status = _read_json(urllib.request.Request(f"{base_url.rstrip('/')}/warp/ptw/{transfer_id}/status", method="GET"))
    if ptw_status.get("status") != "granted":
        raise SystemExit(f"ptw is not ready: {ptw_status.get('status')}")
    sha256_hex = _hash_file_with_chunks(file_path, config.transfer.chunk_size_bytes)["sha256"]
    init, finalize = _upload_via_ptw(
        config,
        file_path,
        base_url,
        transfer_id,
        str(ptw_status["target"]),
        str(ptw_status.get("relay_peer") or ptw_status["target"]),
        str(ptw_status["resolved_zone"]),
        "deliver",
        sha256_hex,
    )
    print(f"uploaded {file_path.name} via PTW {transfer_id}")
    print(init["transfer_id"])
    print(finalize["final_path"])


def show_recent(config, limit: int) -> None:
    state_dir = Path(config.storage.state_dir)
    records = sorted(state_dir.glob("tr_*.json"), key=lambda path: path.stat().st_mtime, reverse=True)
    if not records:
        print("no transfers found")
        return

    for path in records[:limit]:
        data = json.loads(path.read_text())
        timestamp = _format_timestamp(data.get("completed_at") or data.get("created_at"))
        route = f"{data.get('sender', '?')}->{data.get('target', '?')}"
        location = data.get("final_path") or data.get("temp_path") or "-"
        print(
            f"{timestamp}\t{route}\t{data.get('resolved_zone', '-')}\t"
            f"{data.get('state', '-')}\t{data.get('filename', '-')}\t{location}"
        )


def _upload_in_chunks(
    upload_url: str,
    status_url: str,
    file_path: Path,
    chunk_size: int,
    progress: TransferProgress,
) -> None:
    offset = 0
    failures = 0
    file_size = file_path.stat().st_size

    with file_path.open("rb") as handle:
        while offset < file_size:
            handle.seek(offset)
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            try:
                upload = _put_chunk(upload_url, chunk, file_path, offset)
                remote_offset = int(upload.get("next_offset", upload.get("received_bytes", 0)))
                if remote_offset <= offset:
                    raise SystemExit(f"upload stalled at offset {offset}")
                progress.advance(remote_offset - offset, delta_chunks=1)
                offset = remote_offset
                failures = 0
            except RequestFailure:
                failures += 1
                if failures > 5:
                    raise SystemExit("chunk upload failed too many times; aborting")
                status = _read_json_raw(urllib.request.Request(status_url, method="GET"), timeout=10)
                remote_offset = int(status.get("received_bytes", 0))
                if remote_offset < 0 or remote_offset > file_size:
                    raise SystemExit(f"remote reported invalid offset: {remote_offset}")
                progress.sync(remote_offset, completed_chunks=math.ceil(remote_offset / max(1, chunk_size)))
                offset = remote_offset
    progress.finish()


def _upload_in_parallel_chunks(
    chunk_upload_url: str,
    file_path: Path,
    chunk_size: int,
    lanes: int,
    chunk_count: int,
    progress: TransferProgress,
) -> None:
    indices = list(range(chunk_count))

    def upload_one(index: int) -> int:
        start = index * chunk_size
        with file_path.open("rb") as handle:
            handle.seek(start)
            chunk = handle.read(chunk_size)
        if not chunk:
            raise SystemExit(f"empty chunk read at index {index}")
        failures = 0
        while True:
            try:
                _put_index_chunk(chunk_upload_url, chunk, file_path, index)
                return len(chunk)
            except RequestFailure as exc:
                failures += 1
                if failures > 5:
                    raise SystemExit(f"chunk {index} failed too many times: {exc}") from exc

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, lanes)) as executor:
        futures = [executor.submit(upload_one, index) for index in indices]
        for future in concurrent.futures.as_completed(futures):
            progress.advance(future.result(), delta_chunks=1)
    progress.finish()


def _request_ptw(
    config,
    file_path: Path,
    base_url: str,
    peer_id: str,
    route_peer_id: str,
    zone: str | None,
    intent: str,
    file_info: dict[str, object],
    lanes: int | None,
) -> dict[str, object]:
    file_size = file_path.stat().st_size
    chunk_size = int(file_info["chunk_size"])
    chunks = [{"index": index, "sha256": sha256_hex} for index, sha256_hex in enumerate(file_info["chunks"])]
    payload = {
        "sender": config.node.id,
        "target": peer_id,
        "filename": file_path.name,
        "intent": intent,
        "total_size": file_size,
        "chunk_count": max(1, math.ceil(file_size / max(1, chunk_size))),
        "chunk_size": chunk_size,
        "requested_lanes": lanes or config.hub.default_requested_lanes,
        "chunks": chunks,
        "relay_peer": route_peer_id if route_peer_id != peer_id else None,
        "sha256": file_info["sha256"],
    }
    if zone:
        payload["zone"] = zone
    return _json_request(f"{base_url.rstrip('/')}/warp/ptw", payload)


def _upload_via_ptw(
    config,
    file_path: Path,
    base_url: str,
    transfer_id: str,
    peer_id: str,
    route_peer_id: str,
    zone: str | None,
    intent: str,
    sha256_hex: str,
) -> tuple[dict[str, object], dict[str, object]]:
    init_payload = {
        "intent": intent,
        "sender": config.node.id,
        "target": peer_id,
        "relay_peer": route_peer_id if route_peer_id != peer_id else None,
        "ptw_transfer_id": transfer_id,
        "filename": file_path.name,
        "size_bytes": file_path.stat().st_size,
        "sha256": sha256_hex,
    }
    if zone:
        init_payload["zone"] = zone

    init = _json_request(f"{base_url.rstrip('/')}/warp/init", init_payload)
    upload_url = f"{base_url.rstrip('/')}{init['upload_url']}"
    chunk_upload_url = init.get("chunk_upload_url")
    status_url = f"{base_url.rstrip('/')}{init['status_url']}"
    chunk_size = int(init.get("chunk_size_bytes") or config.transfer.chunk_size_bytes)
    granted_lanes = int(init.get("granted_lanes") or 1)
    chunk_count = max(1, math.ceil(file_path.stat().st_size / max(1, chunk_size)))
    progress = TransferProgress(file_path.stat().st_size, chunk_count, granted_lanes if chunk_upload_url else 1)
    if chunk_upload_url and granted_lanes > 1:
        _upload_in_parallel_chunks(
            f"{base_url.rstrip('/')}{chunk_upload_url}",
            file_path,
            chunk_size,
            granted_lanes,
            chunk_count,
            progress,
        )
    else:
        _upload_in_chunks(upload_url, status_url, file_path, chunk_size, progress)
    finalize_url = f"{base_url.rstrip('/')}{init['finalize_url']}"
    finalize = _json_request(finalize_url, {"sha256": sha256_hex, "overwrite": True})
    return init, finalize


def parse_target(target_arg: str) -> tuple[str, str | None]:
    if ":" not in target_arg:
        return target_arg, None
    peer_id, zone = target_arg.split(":", 1)
    return peer_id, zone or None


def resolve_peer_id(config, target: str) -> str:
    normalized_target = _normalize_name(target)

    local_aliases = {_normalize_name(config.node.id), _normalize_name(config.node.label)}
    if normalized_target in local_aliases:
        return config.node.id

    for peer_id, peer in config.peers.items():
        peer_aliases = {_normalize_name(peer_id), _normalize_name(peer.label)}
        if normalized_target in peer_aliases:
            return peer_id

    raise SystemExit(f"unknown peer: {target}")


def _normalize_name(value: str) -> str:
    return value.strip().casefold()


def health_url_for(config, target: str | None) -> str:
    if target is None:
        return f"{config.server.public_base_url.rstrip('/')}/health"

    peer_id = resolve_peer_id(config, target)
    if peer_id == config.node.id:
        return f"{config.server.public_base_url.rstrip('/')}/health"
    peer = config.peers[peer_id]
    return f"{peer.base_url.rstrip('/')}/health"


def _base_url_for_target(config, target: str | None) -> str:
    if target is None:
        return f"{config.server.public_base_url.rstrip('/')}"
    peer_id = resolve_peer_id(config, target)
    if peer_id == config.node.id:
        return f"{config.server.public_base_url.rstrip('/')}"
    return f"{config.peers[peer_id].base_url.rstrip('/')}"


def _select_route_peer(config, target_peer_id: str, intent: str) -> str:
    if intent != "deliver":
        return target_peer_id
    if target_peer_id == "B":
        return target_peer_id
    if config.node.id == "B" and target_peer_id != config.node.id:
        return config.node.id
    if "B" in config.peers and target_peer_id != config.node.id:
        return "B"
    return target_peer_id


def probe_health(config, target: str) -> dict[str, object]:
    request = urllib.request.Request(health_url_for(config, target), method="GET")
    try:
        with urllib.request.urlopen(request, timeout=config.probe.peer_timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
            ok = response.status == 200 and bool(payload.get("ok", True))
            return {
                "ok": ok,
                "http_status": response.status,
                "reported_ok": payload.get("ok"),
                "payload": payload,
                "error": "" if ok else str(payload.get("critical_error") or payload.get("error") or "target reported unhealthy"),
            }
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        return {"ok": False, "http_status": exc.code, "error": f"http {exc.code}: {body}".strip()}
    except urllib.error.URLError as exc:
        return {"ok": False, "error": str(exc)}


def _json_request(url: str, payload: dict[str, object]) -> dict[str, object]:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    return _read_json(request)


def _put_bytes(url: str, payload: bytes, file_path: Path) -> dict[str, object]:
    content_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type": content_type,
            "Content-Length": str(len(payload)),
        },
        method="PUT",
    )
    return _read_json(request)


def _put_chunk(url: str, payload: bytes, file_path: Path, offset: int) -> dict[str, object]:
    content_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    request = urllib.request.Request(
        f"{url}?offset={offset}",
        data=payload,
        headers={
            "Content-Type": content_type,
            "Content-Length": str(len(payload)),
        },
        method="PUT",
    )
    return _read_json_raw(request, timeout=30)


def _put_index_chunk(url: str, payload: bytes, file_path: Path, index: int) -> dict[str, object]:
    content_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    request = urllib.request.Request(
        f"{url}?index={index}",
        data=payload,
        headers={
            "Content-Type": content_type,
            "Content-Length": str(len(payload)),
        },
        method="PUT",
    )
    return _read_json_raw(request, timeout=30)


def _read_json(request: urllib.request.Request) -> dict[str, object]:
    try:
        return _read_json_raw(request, timeout=10)
    except RequestFailure as exc:
        raise SystemExit(str(exc)) from exc


def _read_json_raw(request: urllib.request.Request, timeout: int) -> dict[str, object]:
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RequestFailure(f"{request.method} {request.full_url} failed: {exc.code} {body}") from exc
    except urllib.error.URLError as exc:
        raise RequestFailure(f"{request.method} {request.full_url} failed: {exc}") from exc


def _hash_file_with_chunks(path: Path, chunk_size: int) -> dict[str, object]:
    import hashlib

    hasher = hashlib.sha256()
    chunk_hashes: list[str] = []
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
            chunk_hashes.append(hashlib.sha256(chunk).hexdigest())
    return {
        "sha256": hasher.hexdigest(),
        "chunks": chunk_hashes,
        "chunk_size": chunk_size,
    }


def _format_timestamp(value: str | None) -> str:
    if not value:
        return "-"

    normalized = value.replace("Z", "+00:00")
    timestamp = datetime.fromisoformat(normalized)
    return timestamp.strftime("%Y-%m-%d %H:%M:%S")


def _probe_status_word(ok: bool) -> str:
    return "reachable" if ok else "unreachable"


def _format_bytes(value: int) -> str:
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    size = float(max(0, value))
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            if unit == "B":
                return f"{int(size)}{unit}"
            return f"{size:.1f}{unit}"
        size /= 1024.0


if __name__ == "__main__":
    main()
