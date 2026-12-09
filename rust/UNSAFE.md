# Uses of `unsafe`

Every `unsafe` block, function and implementation in the port, by crate, with
the reason it is needed. A change that adds one adds it here.

| Crate | Count | What and why |
|---|---|---|
| `opensomeip-common` | 0 | |
| `opensomeip-platform` | 3 | `thread::Locked`: `unsafe impl Sync` (the value is reached only with the mutex held), and one block each in `Deref` and `DerefMut` of its guard, which turn the cell's pointer into a reference while the guard holds the mutex. |
| `opensomeip-someip` | 0 | |
| `opensomeip-serialization` | 0 | |
| `opensomeip-core` | 0 | |
| `opensomeip-e2e` | 0 | |
| `opensomeip-tp` | 0 | |
