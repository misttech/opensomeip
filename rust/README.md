# OpenSOME/IP in Rust

A port of the C++ stack in this repository to Rust: one crate per module under
`src/` and `include/`, with the same behavior, checked against the C++.

| Crate | Ported from | What it holds |
|---|---|---|
| `opensomeip-common` | `src/common`, `include/common` | The `Result` codes and their names. |
| `opensomeip-platform` | `include/platform`, `src/platform` | `Mutex`, `ScopedLock`, `ConditionVariable`, `Thread`, `this_thread`, byte order, `ByteBuffer`, `Vector`, `String`, sockets, the steady clock, and `Locked`, a lock that owns what it guards. One backend so far: `host`, over the Rust standard library and, for sockets, the C library of a 64-bit Linux. |
| `opensomeip-someip` | `src/someip`, `include/someip`, and the E2E header and layout of `include/e2e` | `MessageId`, `RequestId`, `MessageType`, `ReturnCode`, the `Message` with its wire format and validation, `PayloadView`, and the E2E header a message carries. |
| `opensomeip-serialization` | `src/serialization`, `include/serialization` | `Serializer`, `Deserializer` and `DeserializationResult` for the SOME/IP data types: integers, floats, booleans, strings and arrays, big-endian. |
| `opensomeip-core` | `src/core`, `include/core` | `SessionManager` and `Session`. |
| `opensomeip-e2e` | `src/e2e`, `include/e2e` | End-to-End protection: `E2EConfig`, the CRCs, the `E2EProfile` interface and its registry, the basic profile, `E2EProtection`, and the receive policy table. |
| `opensomeip-tp` | `src/tp`, `include/tp` | SOME/IP-TP: `TpSegmenter`, `TpReassembler` and `TpManager`, which carry a message too large for one UDP datagram as segments. |
| `opensomeip-transport` | `src/transport`, `include/transport` | `Endpoint`, the `ITransport` and `ITransportListener` interfaces, `IMulticastTransport`, `MessageRejectionInfo`, `UdpTransport`, `TcpTransport`, `ServiceDemux`, the socket adapter interfaces with `EventDrivenUdpTransport` and `EventDrivenTcpTransport`, and `TransportSession`. |
| `opensomeip-sd` | `src/sd`, `include/sd` | Service Discovery: `SdServer`, which offers services and answers finds and subscriptions, and `SdClient`, which finds services and subscribes to their event groups, over `ServiceInstance`, `SdConfig` and the timing of offers, `SdMessage` with its entries and options, `SdSessionState` (the session counters of one source address) and `MulticastMembership` (retrying a multicast join that failed). |
| `opensomeip-rpc` | `src/rpc`, `include/rpc`, `src/common/callback_storage.h` | Method calls: `RpcClient` (synchronous and asynchronous calls, fire-and-forget requests) and `RpcServer` (method handlers, alone on a transport or beside other services on a `ServiceDemux`). |
| `opensomeip-events` | `src/events`, `include/events` | Events and fields: `EventPublisher` (events, fields with getters and setters, subscriptions with a TTL, multicast above a threshold) and `EventSubscriber` (eventgroup subscriptions, and reading and writing fields). |

Still to come: the C API.

## Building and testing

```sh
cd rust
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --check
cargo build --workspace --no-default-features --target thumbv7em-none-eabihf
```

The last command builds what needs no operating system for a Cortex-M4/M7
with an FPU.

## How it is checked

- **Tests.** Each C++ test that applies has a Rust test with the same name in
  the module it tests. `PORTING.md` says which do not apply and why.
- **The C API.** The port will export the functions of
  `include/capi/opensomeip.h`, so `tests/capi` runs against it unchanged.
- **On a board.** The Zephyr samples are run in C++ and in Rust on a
  simulated NUCLEO-H743ZI, and the Ethernet frames and console output of the
  two are compared.

`PORTING.md` holds the rules a port follows, and `UNSAFE.md` lists every use of
`unsafe` with its reason.
