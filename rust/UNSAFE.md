# Uses of `unsafe`

Every `unsafe` block, function and implementation in the port, by crate, with
the reason it is needed. A change that adds one adds it here.

| Crate | Count | What and why |
|---|---|---|
| `opensomeip-common` | 0 | |
| `opensomeip-platform` | 76 | `thread::Locked` (3): `unsafe impl Sync` (the value is reached only with the mutex held), and one block each in `Deref` and `DerefMut` of its guard, which turn the cell's pointer into a reference while the guard holds the mutex. `host::net` (22): the `extern "C"` block declaring the C library's socket functions, and 21 blocks, each one call to such a function with pointers to live locals of the sizes passed, or a read of a control message the kernel wrote into a local buffer. The `zephyr` backend (51): four `extern "C"` blocks declaring the C shim's functions, 45 blocks that each call one of them (with scalars, or pointers to live locals or to a slice for its length), `unsafe impl Send for Thread` (the handle names a kernel thread the shim owns), the `unsafe extern "C" fn` a new thread starts in, and the block in it that takes back the boxed closure the thread was given. |
| `opensomeip-someip` | 0 | |
| `opensomeip-serialization` | 0 | |
| `opensomeip-core` | 0 | |
| `opensomeip-e2e` | 0 | |
| `opensomeip-tp` | 0 | |
| `opensomeip-transport` | 0 | |
| `opensomeip-sd` | 0 | |
| `opensomeip-rpc` | 0 | |
| `opensomeip-events` | 0 | |
| `opensomeip-capi` | 126 | Every exported function but `opensomeip_capi_version` is an `unsafe extern "C" fn` (105): it takes pointers from C, and the header is its contract (the crate's `# Safety` section). 18 blocks: in the macros that turn a handle or value pointer into a reference (`arg!`, `arg_mut!`), a data pointer and a length into a slice (`bytes!`), and a handle back into its `Box` (`destroy!`); the copies into a caller's buffer (`copy_out` and its callers, `read_bytes`); and the calls of the caller's callbacks. `copy_out` is an `unsafe fn`. `UserData` has `unsafe impl Send` and `Sync`: the header requires a `user_data` usable from the library's threads. |
| `samples/rt` | 7 | The allocator and panic handler of the Zephyr samples: the `extern "C"` block, `unsafe impl GlobalAlloc` with its two `unsafe fn`s and the two calls in them (`k_aligned_alloc` and `k_free` through the shim), and the call of the C panic entry. |
