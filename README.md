# `window-core`

Zero-dependency, `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]` sans-IO Flink/Beam-style event-time windowing engine shared across `actor-core`, Linux `io_uring` Glommio, Tokio, and bare-metal UEFI streaming pipelines.

## Features

- **Window Assigners (`WindowAssigner`)**: Fixed disjoint `Tumbling`, overlapping `Sliding` (capped against hostile `size / slide` OOM ratios), and per-key merging `Session` windows.
- **Watermarks (`WatermarkStrategy`)**: `BoundedOutOfOrderness` automatic tracking or `UpstreamOnly` multi-branch watermark alignment.
- **O(1) Incremental State (`WindowAggregator`)**: `add` / `merge` / `result` accumulators never buffer raw event lists and support session coalescing + `allowed_lateness_ms` re-firings.
- **Deterministic Firing & GC (`WindowEngine`)**: Fires closed windows in strict `(end_ms, start_ms, key)` order, caps `max_active_windows`, and returns truly late or dropped events for side-output routing.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
