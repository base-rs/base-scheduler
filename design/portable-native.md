# Portable Native Composition

## Requirement

`base-scheduler-native` and the selector lifecycle traits build on any target with the standard library, without the readiness selector. With default features disabled:

- `base-scheduler-selector` provides `Selector`, `SelectorDriver`, `SelectorWorker`, and `MonitorHost` with its `MonitorWait`, and has no dependencies. Every other item, and every dependency, requires its `readiness` feature, which is enabled by default.
- `base-scheduler-native` provides `NativeScheduler<S: Selector>` with no default selector, constructed only through `with_selector` or `with_drivers`, and re-exports the three lifecycle traits, with `MonitorHost` and `MonitorWait`. It depends on no platform I/O crate (`socket2`, `async-io`, `polling`, `libc`, `signal-hook` or `windows-sys`), directly or through the selector. Its own `readiness` feature, enabled by default, enables the selector's and supplies `ReadinessSelector` as the default type parameter, `NativeScheduler::new`, `with_options`, `NativeOptions` and the readiness re-exports.

A selector supplied from another crate receives the same forwarding as the workspace's selectors: Native forwards each capability the selector implements, preserving its resource types.

Default features are unchanged, so existing code and the io_uring selector compile without edits. The readiness selector remains limited to Unix and Windows; enabling it elsewhere is a compile error which names the feature.

## Rationale

A unikernel can run Native's executor, timers and stall rescue on its own threads while supplying network and file I/O through its own selector, as `base-kernel` does on the Hermit target (`x86_64-unknown-hermit`). Before this change, Native depended on the whole selector crate for three traits, and that crate's platform dependencies (`socket2` first) refused to build for such targets. A feature keeps the documented structure, in which the selector hooks live in `base-scheduler-selector`, without adding a crate to release; a separate trait crate was considered and rejected for that reason.

## Scope

The `readiness` features and dependency lists of `base-scheduler-selector` and `base-scheduler-native`, the items they gate, and Native's public construction and re-exports. The interface crate, the timers, Tokio and io_uring crates, and all behavior with default features are unaffected. Tests, examples, doctests and benchmarks use the readiness selector and require default features.

## Validation

- `cargo clippy -p base-scheduler-native -p base-scheduler-selector --no-default-features -- -D warnings` succeeds on the host, and `cargo tree -p base-scheduler-native --no-default-features -e normal` lists none of the platform I/O crates above.
- `cargo check -p base-scheduler-native --no-default-features --target x86_64-unknown-hermit`, with Hermit's prebuilt standard library (`rust-std-hermit`) for the matching Rust release, succeeds. A target without the Unix or Windows families is what shows the build is independent of them.
- The workspace tests, clippy and documentation checks pass with default and all features, unchanged.
- A selector defined outside the workspace composes with `NativeScheduler::with_selector` and runs spawned tasks and timers. `base-kernel` boots such a program under QEMU on Hermit.
