# 🔺 DeltaMesh + Warp

> *Three nodes. One mesh. Files find their way home.*

Selected implementation slices from a larger private project.

DeltaMesh is a house-native file mesh for trusted machines on a private network. Warp is the path/bookmark layer that makes those transfers feel immediate.

This preview is not the full operational repo. It is a curated front view: the transport ideas, the semantics, and the code slices that tell the story cleanly.

## What Is This?

DeltaMesh is a peer mesh for moving files between trusted nodes. Not a cloud service. Not consumer sync. A house utility.

Three nodes, each with a role:

- `A` — workstation
- `B` — hub / relay / mailbox
- `C` — weaker or mobile special node

```text
   A  <-->  B  <-->  C
```

## Philosophy

- mesh-shaped, hub-biased
- `send` versus `deliver` is explicit, not hand-wavy
- operator truth matters more than fake simplicity
- direct paths are good when they work; relay is good when reliability matters

## Two Halves, One Surface

### Warp

Warp is the path layer.

```bash
warp save project
warp -p @project/demo.txt
```

The useful trick is portal mode: `warp -p` prints a resolved path so it can be embedded into any command.

### DeltaMesh

DeltaMesh is the transport layer.

```bash
dm send @project/demo.txt B
dm deliver @project/big.iso C --lanes 4
```

Warp finds it. DeltaMesh moves it.

## Included Here

- selected daemon code in `code-slices/warpd/`
- selected wrapper/CLI slices in `code-slices/`
- public-safe example config
- semantics and API docs

## Not Included

- real node configs
- live runtime state
- deployment-specific wiring
- house runbooks and host-specific proofs

## Changelog Snapshot

- `2026-03-17`
  - `send` vs `deliver` semantics locked in as an operator-facing contract
- `2026-03-20`
  - hub/relay semantics documented with explicit state vocabulary
- `2026-03-21`
  - PTW queue model and parallel lane direction became concrete
  - first direct multi-lane upload slice proved on real transfers
- `2026-03-22`
  - public preview assembled from selected code and docs

## Framing

This repo is portfolio code: real implementation, deliberately partial.

The point is to show:

- transport semantics
- relay/hub design
- path-portal UX
- the shape of the working code
