# Deltamesh API Contract

Purpose: `deltameshd` moves files between trusted house nodes over HTTP on top of WireGuard. Version 1 is single-file transfer plus health and witness probing.

Compatibility note:
- The public CLI name is `deltamesh`.
- The HTTP control-plane paths remain under `/warp/*` for v1 compatibility.

## Rules

- Bind only to WireGuard IPs.
- JSON for control plane, raw bytes for upload body.
- Temp write first, final move only after verification.
- A transfer is identified by `transfer_id`.
- Explicit zone beats classifier. If no zone is provided, classify by extension.

## Stage 1 Semantic Contract

This section defines the operator-facing meanings that later relay and resume work must preserve.

### `send` versus `deliver`

- `send` means:
  - make one literal transport attempt to the requested target
  - do not silently route through another node
  - fail honestly if the target path fails
- `deliver` means:
  - satisfy the delivery intent using node policy
  - direct path is preferred when policy allows it
  - relay through `B` or queue on `B` is allowed when policy says so
  - status must tell the operator whether the file reached the hub, the target, or neither

### Delivery meanings

For relay-aware delivery, these meanings must stay explicit:

- `delivered_to_hub`:
  - `B` has verified and stored the artifact durably enough to resume or forward later
  - this is not the same as target completion
- `delivered_to_target`:
  - the final destination node has verified and placed the artifact into its final zone
- `awaiting_target`:
  - the hub has the artifact, but target-side completion has not happened yet

### Relay state vocabulary

These states are the intended shared vocabulary for queue/status views:

- `direct_pending`
- `uploading_to_target`
- `delivered_to_target`
- `failed_direct`
- `queued_on_relay`
- `uploading_to_relay`
- `delivered_to_hub`
- `awaiting_target`
- `forwarding_to_target`
- `completed`
- `failed`
- `expired`

Notes:

- `completed` means the target got the file.
- `delivered_to_hub` means the hub got the file, not the target.
- `failed_direct` is useful when a later policy might still choose relay.

### Queue/status surfaces

Stage 1 semantics assume these operator surfaces, even if CLI/API support is added later:

- `dm recent`
  - sender-side recent transfers
- `dm status <transfer_id>`
  - one transfer, including relay progress and last error
- `dm queue`
  - pending jobs currently held on a relay node

Minimum status fields for relay-aware transfers:

- `transfer_id`
- `intent`
- `sender`
- `target`
- `relay_peer`
- `state`
- `delivered_to_hub_at`
- `delivered_to_target_at`
- `queue_expires_at`
- `last_error`

### Admission and retention rules

When `B` acts as mailbox/relay, the contract needs explicit guardrails:

- per-file size limit
- queue item limit
- queue byte limit
- TTL for pending jobs
- defined eviction or rejection behavior when the hub is nearly full

### Security note

For the ugly first prototype, trusted WireGuard peers may be enough.

But the contract should treat explicit node auth as deferred, not nonexistent:

- shared secret or token exchange is not required for the first prototype pass
- hardened multi-node relay should not pretend auth is solved by silence

## `GET /health`

Purpose: liveness and basic local checks.

Response `200`:

```json
{
  "ok": true,
  "node": "B",
  "writable": true,
  "temp_writable": true,
  "zones_ok": true,
  "time": "2026-03-17T07:30:00Z"
}
```

## `GET /ready`

Purpose: readiness for real work.

Response `200`:

```json
{
  "ok": true,
  "node": "B",
  "config_loaded": true,
  "classifier_loaded": true,
  "critical_error": ""
}
```

## `POST /warp/init`

Purpose: begin a transfer and resolve zone/path intent.

Request:

```json
{
  "sender": "A",
  "filename": "note.md",
  "size_bytes": 1420,
  "sha256": "optional-hex",
  "zone": "home"
}
```

Notes:
- `zone` is optional.
- If `zone` is missing, receiver classifies by extension.

Response `200`:

```json
{
  "ok": true,
  "transfer_id": "tr_01HXYZ...",
  "node": "B",
  "resolved_zone": "home",
  "chunk_size_bytes": 8388608,
  "temp_path": "/srv/warp/tmp/tr_01HXYZ....part",
  "upload_url": "/warp/blob/tr_01HXYZ...",
  "finalize_url": "/warp/finalize/tr_01HXYZ...",
  "status_url": "/warp/status/tr_01HXYZ..."
}
```

Failure cases:
- `400` invalid request
- `409` unsupported zone or extension
- `413` file too large

## `PUT /warp/blob/{transfer_id}`

Purpose: upload file body for a transfer.

Request body:
- raw chunk bytes

Headers:
- `Content-Length`

Query parameters:
- `offset`
  - required for chunk/resume mode
  - must match the receiver's current `received_bytes`

Response `200`:

```json
{
  "ok": true,
  "transfer_id": "tr_01HXYZ...",
  "received_bytes": 8388608,
  "next_offset": 8388608
}
```

Failure cases:
- `404` unknown transfer
- `409` transfer already finalized
- `409` offset mismatch

## `POST /warp/finalize/{transfer_id}`

Purpose: verify and move temp file into the final zone.

Request:

```json
{
  "sha256": "optional-hex",
  "overwrite": true
}
```

Response `200`:

```json
{
  "ok": true,
  "transfer_id": "tr_01HXYZ...",
  "final_path": "/srv/warp/incoming/home/note.md",
  "sha256": "computed-hex",
  "size_bytes": 1420
}
```

Failure cases:
- `404` unknown transfer
- `409` checksum mismatch
- `409` final file exists and overwrite is false

## `GET /warp/status/{transfer_id}`

Purpose: inspect transfer progress/result.

Response `200`:

```json
{
  "ok": true,
  "transfer_id": "tr_01HXYZ...",
  "intent": "deliver",
  "sender": "A",
  "target": "C",
  "relay_peer": "B",
  "state": "awaiting_target",
  "filename": "note.md",
  "resolved_zone": "home",
  "received_bytes": 1420,
  "size_bytes": 1420,
  "chunk_size_bytes": 8388608,
  "target_received_bytes": 710,
  "downstream_transfer_id": "tr_01DOWN...",
  "final_path": "/srv/warp/incoming/home/note.md",
  "delivered_to_hub_at": "2026-03-17T07:30:03Z",
  "delivered_to_target_at": null,
  "queue_expires_at": "2026-03-20T07:30:00Z",
  "retry_count": 1,
  "last_attempt_at": "2026-03-17T07:31:00Z",
  "error": ""
}
```

States:
- `direct_pending`
- `initialized`
- `uploading`
- `uploading_to_target`
- `uploading_to_relay`
- `uploaded`
- `delivered_to_target`
- `completed`
- `failed_direct`
- `failed`
- `expired`

Relay-aware future states:
- `queued_on_relay`
- `delivered_to_hub`
- `awaiting_target`
- `forwarding_to_target`

Interpretation:
- `completed` remains target-side success
- `delivered_to_hub` is durable relay success only
- `awaiting_target` means the relay has the artifact but the final target does not

## `GET /warp/queue`

Purpose: inspect relay-held pending work on a node such as `B`.

Response `200`:

```json
{
  "ok": true,
  "node": "B",
  "items": [
    {
      "transfer_id": "tr_01HXYZ...",
      "intent": "deliver",
      "sender": "A",
      "target": "C",
      "relay_peer": "B",
      "state": "awaiting_target",
      "filename": "note.md",
      "resolved_zone": "home",
      "size_bytes": 1420,
      "received_bytes": 1420,
      "target_received_bytes": 710,
      "downstream_transfer_id": "tr_01DOWN...",
      "created_at": "2026-03-17T07:30:00Z",
      "delivered_to_hub_at": "2026-03-17T07:30:03Z",
      "queue_expires_at": "2026-03-20T07:30:00Z",
      "retry_count": 1,
      "last_attempt_at": "2026-03-17T07:31:00Z",
      "error": ""
    }
  ]
}
```

Notes:
- This is a relay/operator view, not sender-side history.
- The queue only shows work that the local node currently holds on behalf of another target.

## `POST /warp/forward/{transfer_id}`

Purpose: tell a relay node such as `B` to forward one queued job to its final target.

Response `200`:

```json
{
  "ok": true,
  "transfer_id": "tr_01HXYZ...",
  "state": "completed",
  "target": "C",
  "final_path": "/srv/warp/incoming/home/note.md",
  "delivered_to_target_at": "2026-03-17T07:35:00Z",
  "retry_count": 2,
  "last_attempt_at": "2026-03-17T07:34:55Z",
  "error": ""
}
```

Notes:
- This is an explicit operator action for now.
- Background forwarding is not implied yet.
- If the forward fails, the relay job should remain truthful about whether the hub still has the artifact.

## `POST /warp/forward-pending`

Purpose: ask the relay node to retry every currently pending relay job it still holds.

Response `200`:

```json
{
  "ok": true,
  "node": "B",
  "attempted": 1,
  "completed": 1,
  "failed": 0,
  "items": [
    {
      "transfer_id": "tr_01HXYZ...",
      "state": "completed",
      "target": "C",
      "retry_count": 2,
      "last_attempt_at": "2026-03-17T07:34:55Z",
      "error": ""
    }
  ]
}
```

Notes:
- This is still explicit retry, not chunk resumability.
- Its job is to retry queued relay delivery when the target becomes reachable again.

## Stage 8 Base Reality

What is real now:

- `A -> B` upload is chunked
- the daemon tracks `received_bytes`
- resume is based on the receiver's current offset truth
- finalize refuses incomplete uploads

What is not real yet:

- no chunk manifest per chunk hash
- no background spool-stream relay

## Stage 8.1 Partial Reality

What is real now:

- for relay jobs, `B` can initialize a downstream transfer on `C`
- after chunk `n` is durably on `B`, `B` can push chunk `n` onward to `C`
- `status` on `B` exposes:
  - `received_bytes`
  - `target_received_bytes`
  - `downstream_transfer_id`

Observed shape:

- after the first chunk upload to `B`, both `B` and `C` can already report the same received offset
- `B` no longer has to wait for a full file before starting the `B -> C` leg

What is not real yet:

- no background worker that keeps streaming automatically without operator actions
- no dual-watermark scheduler or backpressure model
- no chunk manifest / per-chunk hash verification

## `POST /probe`

Purpose: ask one node to witness-probe another node.

Request:

```json
{
  "target": "B",
  "requester": "A",
  "requester_can_reach_target": false
}
```

Response `200`:

```json
{
  "ok": true,
  "observer": "C",
  "target": "B",
  "requester": "A",
  "requester_can_reach_target": false,
  "latency_ms": 84,
  "classification": "local_route_issue",
  "target_http_status": 200,
  "target_reported_ok": true,
  "error": ""
}
```

Notes:
- `probe` is observation only in v1.
- If requester context is omitted, `classification` falls back to `observation_only`.
- Classification meanings:
  - `local_route_issue`: requester failed, witness succeeded
  - `target_down`: requester failed, witness failed
  - `inconsistent_visibility`: requester succeeded, witness failed
  - `reachable`: requester succeeded, witness succeeded
- No remote restart or heal action is implied.

## Local Journal Shape

Suggested per-transfer record:

```json
{
  "transfer_id": "tr_01HXYZ...",
  "intent": "send",
  "sender": "A",
  "target": "B",
  "relay_peer": null,
  "filename": "note.md",
  "resolved_zone": "home",
  "state": "completed",
  "size_bytes": 1420,
  "sha256": "computed-hex",
  "created_at": "2026-03-17T07:30:00Z",
  "delivered_to_hub_at": null,
  "completed_at": "2026-03-17T07:30:03Z",
  "queue_expires_at": null,
  "error": ""
}
```

Relay-aware extension:

```json
{
  "transfer_id": "tr_01HXYZ...",
  "intent": "deliver",
  "sender": "A",
  "target": "C",
  "relay_peer": "B",
  "filename": "note.md",
  "resolved_zone": "home",
  "state": "awaiting_target",
  "size_bytes": 1420,
  "sha256": "computed-hex",
  "created_at": "2026-03-17T07:30:00Z",
  "delivered_to_hub_at": "2026-03-17T07:30:03Z",
  "completed_at": null,
  "queue_expires_at": "2026-03-20T07:30:00Z",
  "error": ""
}
```

## Out of Scope For v1

- Chunk resumability
- WebSocket progress streams
- Cross-node healing/restart
- Multi-file bundle semantics
- Distributed conflict resolution
