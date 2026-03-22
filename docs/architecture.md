# Architecture

DeltaMesh + Warp has two jobs:

- resolve file locations cleanly
- move files across a trusted multi-node network honestly

## Shape

```text
operator
  |
  | dm / warp
  v
wrapper layer
  |
  +--> Warp path resolution
  |
  +--> DeltaMesh CLI
          |
          v
       warpd service on each node
          |
          +--> direct upload
          +--> PTW admission
          +--> relay / queue / forward
```

## Interesting Boundaries

- `send`
  - one literal transport attempt
- `deliver`
  - outcome request with policy freedom
- `B`
  - stronger node allowed to absorb instability
- Warp
  - path/bookmark layer, not the transport itself

## Why It’s Worth Showing

The interesting part is not “HTTP uploads exist.”

The interesting part is:

- outcome semantics versus direct semantics
- explicit relay states
- PTW as a queue/admission layer
- multi-lane upload direction without pretending every peer is equal
