# Uses of `unsafe`

Every `unsafe` block, function and implementation in the port, by crate, with
the reason it is needed. A change that adds one adds it here.

| Crate | Count | What and why |
|---|---|---|
| `opensomeip-common` | 0 | |
| `opensomeip-platform` | 25 | `thread::Locked` (3): `unsafe impl Sync` (the value is reached only with the mutex held), and one block each in `Deref` and `DerefMut` of its guard, which turn the cell's pointer into a reference while the guard holds the mutex. `host::net` (22): the `extern "C"` block declaring the C library's socket functions, and 21 blocks, each one call to such a function with pointers to live locals of the sizes passed, or a read of a control message the kernel wrote into a local buffer. |
| `opensomeip-someip` | 0 | |
| `opensomeip-serialization` | 0 | |
| `opensomeip-core` | 0 | |
| `opensomeip-e2e` | 0 | |
| `opensomeip-tp` | 0 | |
| `opensomeip-transport` | 0 | |
| `opensomeip-sd` | 0 | |
| `opensomeip-rpc` | 0 | |
| `opensomeip-events` | 0 | |
