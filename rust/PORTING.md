# Porting a module

1. **One module, one crate; one source file, one Rust module.** `src/tp` and
   `include/tp` become the crate `opensomeip-tp`. Translate with the same data
   structures and algorithms. Every public class, function and constant has a
   counterpart with the same behavior, corner cases included.
2. **Names follow the C++.** `Result::INVALID_ARGUMENT`, `someip_htons` and
   `ScopedLock` keep their names, so a reader can search for either. Methods
   take Rust's snake case, which the C++ already uses.
3. **`Result` is the C++ `Result`.** Operations return the status code, as the
   C++ and the C API do, not `core::result::Result`. A function that hands a
   value back through an out-parameter in C++ returns
   `core::result::Result<T, Result>` instead, spelled in full.
4. **Memory as the dynamic backend has it.** The C++ this port follows is the
   build with `include/platform/dynamic`: messages behind shared pointers,
   payloads in vectors. The port uses `alloc` the same way, and allocates where
   the C++ does. The static backend (`include/platform/static`) is not ported.
5. **Crates are `no_std`.** Only `opensomeip-platform`'s `host` backend uses
   the standard library. Everything else reaches threads, locks, sockets and
   time through `opensomeip-platform`, as the C++ reaches them through
   `platform/*.h`.
6. **A lock owns what it guards.** The C++ keeps a `Mutex` beside the fields it
   protects. Keep those fields in a `platform::thread::Locked` instead, and
   take the lock where the C++ takes it, so the two builds lock in the same
   places. `Mutex` and `ScopedLock` remain for a lock that guards no data.
7. **The same threads.** A class that starts a thread in C++ starts one here,
   for the same work. The order of frames on the wire depends on it.
8. **No new failure modes.** No panic on a path where the C++ returns a
   `Result`. Where the C++ calls `std::terminate`, the port aborts. The build
   aborts on panic, as the C++ library does not let an exception cross the C
   API.
9. **Test parity.** Each C++ test that applies becomes a Rust test with the
   same name, in snake case, in the module it tests. A test that depends on
   something Rust does not have (an exception thrown from a predicate) is named
   in a comment above the module's tests, with the reason.
10. **`unsafe` at the edge.** Only where the language cannot express the
    contract: a foreign function, or a cell behind a lock. Every block has a
    `// SAFETY:` comment, and `UNSAFE.md` lists it.
11. **Keep the comments and the requirement tags.** The `@implements REQ_…`
    tags of the C++ move to the item's documentation as `Implements REQ_…`,
    and test-case tags to the test's.
12. **What C++ has and Rust does not.**
    - Overloads: `to_string(MessageType)` and `to_string(ReturnCode)` become
      `as_str` and `Display` on each type; `deserialize(vector)` and
      `deserialize(pointer, size)` become one function over a slice.
    - A code read from the wire: `MessageType` and `ReturnCode` hold any byte,
      as the C++ enums do after a cast, so they are one-byte structs with
      named constants, not Rust enums.
    - A string of any bytes: `std::string` is not checked to be UTF-8, and the
      C++ copies one from the wire as it is. `platform::containers::String` is
      therefore bytes (`Vec<u8>`), and functions take `&[u8]`.
    - A template over a closed set of types: `serialize_array<T>` becomes a
      function over a trait (`Element`) implemented for exactly those types.
    - A raw pointer handed out from under a lock: the profile registry gives a
      shared pointer (`Arc`) instead, so a profile lives until its last user
      lets go.
    - A virtual interface: a trait. One shared between threads takes `&self`
      and keeps its state behind its own locks, as the C++ class does.
    - A raw pointer to a listener the caller keeps alive: the transport shares
      the listener (`Arc`) and lets go of it when it is replaced or stops.
    - An object whose own thread uses it: the state the thread needs is in an
      inner part behind an `Arc`, and the outer object stops and joins the
      thread when it is dropped, as the C++ destructor does.
    - A constructor that throws: `new` returns `core::result::Result`, with the
      `Result` code nearest the exception.
    - A null pointer: a slice has none, so checks and tests for one drop out.
    - A moved-from object: a Rust move leaves nothing to inspect. Where the
      C++ defines the state left behind, a method does the same
      (`Message::take`).
    - A cycle between modules: `someip` and `e2e` include each other. The
      E2E header and layout a `Message` holds live in `opensomeip-someip`, and
      `opensomeip-e2e` gives them their C++ names again.
    - A table with a capacity: only the static backend bounds its tables.
      The checks for a full table, and the code that recovers from one, are
      absent. A bound the C++ states itself stays
      (`MAX_MULTICAST_MEMBERSHIPS`).
    - A callback that may be null: `Option` of the callback type, and `None`
      for `nullptr`.
    - Overloads: one name each (`call_method_sync` and `call_method_sync_to`).
      A default argument is written out by the caller.
13. **Headers.** Every file starts with the Mist copyright and SPDX lines. A
    file ported from C++ names the files it came from and their copyright
    holder under them.
