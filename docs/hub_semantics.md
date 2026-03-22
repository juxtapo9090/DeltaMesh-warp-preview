# Deltamesh Hub Semantics

Purpose: define the Stage 1 meanings for relay, queue, delivery outcomes, and operator visibility before building relay/resume behavior.

Date: 2026-03-20

## Why This Exists

The risky part is not writing more transfer code.

The risky part is agreeing on:

- what `send` means
- what `deliver` means
- what counts as success when `B` is holding the file but `C` does not have it yet
- what the operator can see when a job is pending, stuck, expired, or failed

This doc is the source of truth for those meanings.

## House Shape

- `A` = workstation
- `B` = stable hub / mailbox / relay
- `C` = weaker or mobile special node

Important asymmetry:

- `A` and `B` are strong peers
- `C` is not required to behave like a stable Linux node all the time
- `B` is allowed to absorb instability on behalf of `C`

## Intent Semantics

### `send`

`send` is a literal transport attempt.

Rules:

- one target is named
- the sender attempts direct transport to that target
- no hidden relay is used
- if the direct path fails, `send` fails

Good use:

- `A -> B`
- `B -> A`
- operator wants an honest direct-path answer

### `deliver`

`deliver` is an outcome request.

Rules:

- the operator asks for the file to reach the target
- policy may choose:
  - direct
  - relay via `B`
  - queue on `B`
  - later capability-specific fallback for `C`
- status must remain honest about whether the file reached the hub or the final target

Good use:

- `A -> C` when the path may wobble
- phone-originated uploads that should land safely on `B` first

## Delivery Meanings

These meanings must stay distinct:

### `delivered_to_hub`

Meaning:

- the relay node has verified and stored the file durably enough to resume, forward, or expire later
- the final target does not necessarily have the file

### `delivered_to_target`

Meaning:

- the target node has verified and placed the file into its final zone
- this is full completion

### `awaiting_target`

Meaning:

- `B` has the file
- `C` does not have the file yet
- no lie should imply that completion already happened

## Route Classes

The first useful policy classes are:

- `direct-only`
  - direct path allowed
  - relay forbidden
- `relay-preferred`
  - direct may be attempted first
  - relay via `B` is acceptable
- `relay-required`
  - upload goes to `B`
  - completion depends on `B` forwarding later

`send` naturally maps to `direct-only`.

`deliver` may map to any of the three, depending on target policy.

## State Model

### Direct path states

- `direct_pending`
- `uploading_to_target`
- `delivered_to_target`
- `failed_direct`
- `expired`

### Relay path states

- `queued_on_relay`
- `uploading_to_relay`
- `delivered_to_hub`
- `awaiting_target`
- `forwarding_to_target`
- `completed`
- `failed`
- `expired`

State meaning notes:

- `completed` is reserved for target-side completion
- `delivered_to_hub` is a useful success, but not the final success
- `failed_direct` exists so policy can still decide whether to relay next

## State Transitions

### Direct

Happy path:

`direct_pending -> uploading_to_target -> delivered_to_target`

Failure path:

`direct_pending -> uploading_to_target -> failed_direct`

### Relay

Happy path:

`queued_on_relay -> uploading_to_relay -> delivered_to_hub -> awaiting_target -> forwarding_to_target -> completed`

Failure examples:

- `uploading_to_relay -> failed`
- `awaiting_target -> expired`
- `forwarding_to_target -> awaiting_target`
- `forwarding_to_target -> failed`

Important truth:

- a job may succeed at the hub and still fail at the target
- the operator must be able to see that split clearly

## Operator Visibility

Minimum useful surfaces:

### `dm status <transfer_id>`

Should expose:

- `transfer_id`
- `intent`
- `sender`
- `target`
- `relay_peer`
- `state`
- `created_at`
- `delivered_to_hub_at`
- `delivered_to_target_at`
- `queue_expires_at`
- `last_error`

### `dm queue`

Should expose pending relay jobs on `B`:

- queued jobs
- awaiting target jobs
- stuck jobs
- expired jobs

Useful filters later:

- `--target C`
- `--state awaiting_target`
- `--limit 20`

### `dm recent`

Should remain the light sender-side history view.

It does not replace queue inspection on `B`.

## Admission Rules For `B`

The hub needs explicit limits.

Minimum set:

- `max_file_size_bytes`
- `max_queue_items`
- `max_queue_bytes`
- `pending_ttl_seconds`

Policy when the hub is nearly full must be explicit:

- reject new jobs
- or evict expired jobs first
- but do not silently accept work that cannot be retained

## Security Note

Ugly prototype assumption:

- trusted WireGuard peers may be enough for the first build pass

But this is deferred debt, not solved design:

- relay and queue semantics should leave room for explicit node auth later
- future hardening should support shared secrets or signed node tokens

## First Implementation Scope

Stage 2 should prove all of this with the smallest ugly working prototype:

- upload to `B`
- store queued job on `B`
- expose truthful status
- forward to target later
- let the operator trigger one explicit forward action
- keep failed forward jobs in queue with retry metadata
- allow explicit retry of pending relay work when the target comes back
- tolerate one interrupted upload flow strongly enough to teach the next design lesson

If that prototype feels awkward in Python for concurrency, streaming, or queue safety, that becomes a real argument for the Rust daemon phase.
