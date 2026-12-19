# Aeron Rust bindings

Research for the Aeron transport in
[structured payloads](https://github.com/lfn3/rust-messaging/pull/31)
(`design/structured-payloads.md`, "Aeron" section). That design reads requests
in place by peeking ahead with an image's controlled peek and moving the image
position forward to a low-water mark as handlers finish.

Checked on 2026-12-18 against crate sources from crates.io, upstream Aeron at
tag [`1.54.4`](https://github.com/aeron-io/aeron/tree/1.54.4), and docs.rs.
Line links into Aeron point at that tag; the C sources bundled in
`rusteron-client` 0.3.8 are byte-identical to it for every file cited here.

## Summary

- **Aeron removed controlled peek and setting the image position.** Both were
  deprecated in 1.52.0 and removed in 1.53.0 (2026-08-26), in Java, C and the
  C++ wrapper. No binding of a current Aeron can offer them. The design's
  read-ahead mechanism needs to change, not just its binding.
- Even before removal, `aeron_image_set_position` only moved forward and only
  within the current term.
- What the C API still allows is enough for a narrower form of in-place reads:
  a controlled poll that returns `ABORT` leaves the position at that fragment,
  and the fragment's memory stays mapped and unchanged until the position
  moves. So each image can hold its oldest unfinished message in place, but
  cannot read past it without copying.
- **Decision: conform to Aeron.** Handlers for one image run in order, one at
  a time, each reading its request in place while the position waits for it.
  No read-ahead and no copy-out (see "In-order handling").
- **Recommended binding: `rusteron-client`** (with `rusteron-media-driver` for
  tests). It wraps the current C client, is released weekly, exposes images,
  controlled poll, retained images, the counters reader and an RAII
  `try_claim`. Its weak spot is Windows: not tested in CI, and no prebuilt
  libraries.

## What the transport needs

From the design: per-image controlled reads; holding a fragment's buffer after
its callback while the position stays put; releasing in order; a copy-out
path; guards that cannot outlive the mapped log; `tryClaim` up to the maximum
payload length; and a poll loop that fits a tokio server.

## Upstream: peek and set-position are gone

- Deprecation commit
  [`b9e07dc`](https://github.com/aeron-io/aeron/commit/b9e07dc0507d0bee5a90ba24d1938c9cf0a03519)
  (Java): the API "was added for Artio and is no longer used there", and is
  called "a massive footgun".
- C removal
  [`e3fe1f2`](https://github.com/aeron-io/aeron/commit/e3fe1f2feaccfa4c768df5b9e1f4462a77995713)
  deletes `aeron_image_set_position` and `aeron_image_controlled_peek` from
  `aeron_image.c`, `aeronc.h` and the C++ wrapper's `Image.h` (133 lines from
  `aeron_image.c`).
- The 1.53.0 changelog lists it as a breaking change; 1.52.0 announced it.
- The removed `aeron_image_set_position` called
  [`aeron_image_validate_position`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_image.h#L100-L123),
  which rejects any position below the current one or past the end of the
  current term. That helper still exists.
- `aeronc.h` at 1.54.4 declares no peek or set-position function for images
  (the `aeron_image_*` list ends at
  [`aeron_image_controlled_fragment_assembler_handler`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeronc.h#L2396)).

Last versions that still have them (deprecated): Aeron 1.52.x,
`libaeron-sys` 1.52.2, `rusteron-client` 0.2.5 (bundles 1.52.2; its generated
`AeronImage::controlled_peek` and `set_position` are marked `#[deprecated]`).

## Candidates

| Crate | Latest | Released | Licence | Kind | Aeron | Activity |
|---|---|---|---|---|---|---|
| [`rusteron-client`](https://crates.io/crates/rusteron-client) (+ `-media-driver`, `-archive`, `-code-gen`) | 0.3.8 | 2026-12-11 | MIT OR Apache-2.0 | Generated safe wrapper over the C client | 1.54.4 | 170 versions; 0.3.0–0.3.8 within Nov–Dec 2026 |
| [`libaeron-sys`](https://crates.io/crates/libaeron-sys) (+ `libaeron_driver-sys`, `libaeron_archive_c_client-sys`) | 1.54.4 | 2026-12-11 | Apache-2.0 | Raw bindgen FFI to the C client | 1.54.4 (version = Aeron's) | Follows each Aeron release |
| [`aeron-rs`](https://crates.io/crates/aeron-rs) | 0.1.8 | 2025-01-15 | Apache-2.0 | Pure Rust port of the C++ client | ~2020 (CnC 0.0.16) | Last commit 2026-04-08 |
| [`aeron`](https://crates.io/crates/aeron) | 0.2.0 | 2024-09-15 | Apache-2.0 | Fork of `aeron-rs` plus archive codecs | as `aeron-rs` | One release |
| [`aeron-glide`](https://crates.io/crates/aeron-glide) | 0.5.0 | 2026-10-29 | Apache-2.0 | Wrapper over the C++ API via `cxx` | 1.54.0 (downloaded at build) | 9 releases since Jul 2026, 2 stars |
| [`aeron-client`](https://crates.io/crates/aeron-client) | 0.1.0 | 2023-04-20 | MIT OR Apache-2.0 | Empty placeholder (`src/lib.rs` is empty) | — | — |

Not bindings, so not assessed: `rusteron-rb` (ring buffers, older
`mimran1980/rusteron` line, last release 2025-04-02), `ergo-aeron-*`,
`steady_state_aeron`, `nanofix-aeron`, `aeron-rpc`, the `uc_*` cluster crates.

Sources: crates.io API (`/api/v1/crates/<name>`) for versions, dates and
licences; GitHub API for repository activity.

## rusteron-client

Repository [`gsrxyz/rusteron`](https://github.com/gsrxyz/rusteron); links below
are at the 0.3.8 commit
[`64bd395`](https://github.com/gsrxyz/rusteron/tree/64bd3953c1b08ab062b9c6818130af77040b9622).
The Rust API is generated from Aeron's headers; the generated files are
checked in under `rusteron-client/docs-rs/` and match the published crate.
Abbreviations: `aeron.rs` and `aeron_custom.rs` are in that folder.

**Status.** Describes itself as "used in production for low-latency trading
since early 2025". Bundles Aeron's sources (`aeron/version.txt` = 1.54.4).

**Read in place.**

- No controlled peek or set-position (upstream removed them).
- Controlled poll with action codes on subscriptions and on single images:
  [`AeronImage::controlled_poll`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L14217),
  plus `bounded_controlled_poll` and `block_poll`. The handler returns
  `aeron_controlled_fragment_handler_action_t`
  ([trait](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L34666)).
- Individual images:
  [`image_at_index`, `image_by_session_id`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron_custom.rs#L724-L758)
  return a retained `AeronImage` (released on drop); `for_each_image` lends
  them.
- [`AeronImage::subscriber_position_id`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L14827)
  and the safe
  [`AeronCountersReader::addr(counter_id) -> *mut i64`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L10539)
  together reach the subscriber position counter (see "Gaps").
- Raw FFI is public as `rusteron_client::bindings`
  ([`src/lib.rs` L23](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/src/lib.rs#L23)).

**Holding a fragment.**

- Callbacks receive `buffer: &[u8]` with an anonymous lifetime, so the slice
  cannot leave the callback in safe code. Holding it needs `unsafe` (keep the
  pointer and length). The README says buffers, headers and image views are
  valid only during the callback.
- What makes holding sound in practice, from the C client and driver:
  - A controlled poll that returns `ABORT` rewinds only that fragment and
    leaves the position at its start
    ([`aeron_image.c` L402-L433](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_image.c#L402-L433)).
    `CONTINUE`d fragments before it in the same poll are committed.
  - The publisher can write at most half a term ahead of the slowest
    subscriber
    ([`aeron_producer_window_length`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-driver/src/main/c/aeron_driver_context.h#L469-L479),
    [IPC limit](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-driver/src/main/c/aeron_ipc_publication.c#L313-L321)),
    so data at or after the subscriber position is not overwritten.
  - Data behind the position is not safe: the IPC publication zeroes the log
    up to the slowest subscriber's position
    ([`aeron_ipc_publication.c` L316](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-driver/src/main/c/aeron_ipc_publication.c#L316)),
    and network images clean up to one term behind it
    ([`aeron_publication_image.c` L547](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-driver/src/main/c/aeron_publication_image.c#L547)).
    So "advance, then keep reading behind the position" is not an option.
- When an image goes away: in the C client a removed image lingers until its
  reference count reaches zero, and only then is its log buffer released
  ([`aeron_client_conductor_check_lingering_resources`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_client_conductor.c#L1465-L1511)).
  There is no timer. Retaining the image
  ([`image_at_index` increments the count](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_subscription.c#L327))
  therefore keeps the mapping alive; rusteron's retained `AeronImage` does
  this and releases on drop. Closing the client deletes lingering images
  regardless
  ([`aeron_client_conductor_on_close`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_client_conductor.c#L2866-L2899)),
  so guards must not outlive the `Aeron` client. The design's "unmapped after
  a linger period" is Java behaviour, not the C client's.
- Image available and unavailable handlers: yes
  (`AeronAvailableImageCallback`, `AeronUnavailableImageCallback`, passed to
  `async_add_subscription`). They run on the conductor thread and must not
  poll (rusteron
  [thread-safety notes](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/docs/thread-safety.md)).

**Zero-copy send.**

- [`try_claim_owned(length) -> AeronClaim<'_>`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron_custom.rs#L1624)
  on both `AeronPublication` and `AeronExclusivePublication`.
  [`AeronClaim`](https://docs.rs/rusteron-client/0.3.8/rusteron_client/struct.AeronClaim.html)
  gives `data() -> &mut [u8]`, `commit(self)`, `abort(self)`, and aborts on
  drop. A raw `try_claim_raw` with a reusable `AeronBufferClaim` also exists.
- `max_payload_length()` on
  [publications](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L20255)
  and
  [exclusive publications](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/rusteron-client/docs-rs/aeron.rs#L11984).
  The C client rejects longer claims
  ([`aeron_publication.c` L647](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_publication.c#L647)).
  It is the MTU less the 32-byte data header; the driver's default MTU is
  1408 for both UDP and IPC (`aeron_driver_context.c` L186-L187), so 1376
  bytes unless configured. The same limit applies on receive: a message
  larger than one frame arrives in fragments and must be reassembled, which
  copies.

**Async and threading** (from the
[thread-safety doc](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/docs/thread-safety.md)):

- `Aeron`, `AeronPublication`, `AeronCounter`, `AeronCountersReader`:
  `Send + Sync`. `AeronSubscription`: `Send`, not `Sync`. Images and exclusive
  publications: neither, enforced by compile-time assertions.
- So one thread owns the subscription and its images and does all polling.
  For tokio: a dedicated poll thread (or a pinned current-thread task) that
  hands guards to handler tasks and receives releases back over a channel.
  Guards carry raw pointers, so their `Send` is ours to justify.
- No allocation, lock or reference count per fragment: the poll passes
  `&mut callback` as `clientd` (README, "The poll path uses no `Rc`, `Arc`,
  `RefCell` or `Mutex`"; visible in `controlled_poll` above). Retaining an
  image boxes a release closure once per image.

**Building and testing.**

- Needs CMake, a C/C++ compiler and libclang for source builds
  ([BUILD.md](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/BUILD.md)).
  The `precompile` feature downloads prebuilt C libraries, for macOS and Linux
  only (README).
- Windows: the build code has Windows branches, but CI runs Ubuntu (x86 and
  arm) and macOS; `windows-latest` is commented out in
  [`ci.yml`](https://github.com/gsrxyz/rusteron/blob/64bd3953c1b08ab062b9c6818130af77040b9622/.github/workflows/ci.yml#L204-L205).
  **Not verified** that it builds on Windows with MSVC.
- Embedded media driver for tests:
  [`AeronDriver::launch_embedded_guard`](https://docs.rs/rusteron-media-driver/0.3.8/rusteron_media_driver/struct.AeronDriver.html)
  in `rusteron-media-driver` stops and joins the driver thread on drop.
  `AeronDriver` is not `Send`.

## libaeron-sys

Repository [`bspeice/libaeron-sys`](https://github.com/bspeice/libaeron-sys).
Raw bindgen output over `aeronc.h`; the crate version is the Aeron version and
a test asserts they match. Bundles Aeron's sources and builds them with CMake
(driver and archive off); a `static` feature links statically and adds
`shell32` and `iphlpapi` on Windows. No `links` key, so other build scripts
cannot find its headers through `DEP_*` variables.

Everything is `unsafe extern "C"`: controlled poll, image retain, counters,
`aeron_publication_try_claim`, `aeron_buffer_claim_commit`/`abort`. It has
exactly what the C client has, so no peek or set-position from 1.53.0 on.
Threading, lifetimes and allocation are left entirely to the caller. Windows
CI: **not verified**.

## aeron-rs (and its fork `aeron`)

A pure Rust port of the C++ client ([`UnitedTraders/aeron-rs`](https://github.com/UnitedTraders/aeron-rs)).
It predates the removal, so its
[`Image`](https://docs.rs/aeron-rs/0.1.8/aeron_rs/image/struct.Image.html)
still has `controlled_peek` (`src/image.rs` L585), `set_position` (L271,
forward-only like Aeron's), `controlled_poll`, and `log_buffers() ->
Arc<LogBuffers>`, which would keep a mapping alive from Rust. `Publication`
and `ExclusivePublication` have `try_claim`. `Image` is `unsafe impl Send +
Sync` (L87-L88).

But it tracks Aeron from around 2020: its `CNC_VERSION` is 0.0.16
(`src/cnc_file_descriptor.rs` L73) while current drivers write 0.2.0
([`aeron_cnc_file_descriptor.h` L26](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_cnc_file_descriptor.h#L26)).
It compares only the major version (`src/aeron.rs` L554), which is 0 for
both, so it would not refuse a current driver; **not verified** whether the
CnC and command layouts still agree. It depends on `nix` unconditionally and
its README's CI badge is Travis; **not verified** whether it builds on Windows.
Tests need an external `aeronmd` on `PATH`; no embedded driver. Five releases
since 2020. The `aeron` crate (0.2.0) is a fork with archive codecs and
the same client code.

Not a fit: it would tie the transport to an unmaintained, version-drifted
protocol implementation for the sake of an API upstream decided to remove.

## aeron-glide

Wraps Aeron's C++ API through `cxx`. Its build script downloads the Aeron
source release (1.54.0 by default, `AERON_VERSION` to override), needs CMake
3.30+, and with its `archive` feature runs Aeron's Gradle build (README). The README says CI tests
Linux and macOS and that Windows builds are experimental. Being on 1.54, it
has no peek either. Young (first release 2026-07-11) with little use; it adds
C++ and `cxx` to the toolchain for no gain over rusteron here.

## In-order handling

Chosen approach, using only the public C API through `rusteron-client`:

- One thread owns the subscription and its retained images and polls each
  image with `controlled_poll`.
- For each fragment it starts the handler with the request borrowed in place
  and polls the handler once. If it finishes, the fragment returns `CONTINUE`.
- If not, the fragment returns `ABORT`: the position stays at its start, and
  that image is not polled again until the handler finishes. The next poll
  delivers the same fragment first; it returns `CONTINUE` and reading goes on.
- A slow handler back-pressures its own publisher, as Aeron expects. Other
  images (other client sessions) carry on independently.
- At most one guard is held per image, so held guards are bounded by the
  number of connected clients. A client that pipelines calls on one
  connection has them handled one at a time.
- Messages longer than one frame (`max_payload_length`, 1376 bytes by default)
  arrive in fragments and are reassembled, which copies.
- `unsafe` is limited to the guard extending the callback's borrow, justified
  by the facts under "Holding a fragment". Guards end before the `Aeron`
  client closes.

## Alternatives considered

The design's per-image read-ahead cannot be had from any current binding.
These would bring back some of it; none is worth its cost:

1. **Copy out past a budget.** As above, but copy a held message out after a
   time or byte budget and keep reading. Lets one session's calls overlap at
   the price of a copy and a policy to tune.
2. **Emulate set-position** with the public API: write the subscriber position
   counter found through `subscriber_position_id` and the counters reader,
   with the same forward-only and term-end checks Aeron used. This is what the
   removed function did (`AERON_SET_RELEASE(*image->subscriber_position, …)`),
   and the client reads that same counter address
   ([`aeron_client_conductor.c` L779](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-client/src/main/c/aeron_client_conductor.c#L779)).
   On its own it adds nothing: without peek there is nothing past the held
   fragment to skip to. Moving the counter backwards after a normal poll is
   not safe, because the driver may already have cleaned the data (IPC cleans
   up to the subscriber position).
3. **Reinstate peek in our own `-sys` crate.** Vendor the Aeron C client
   (as `libaeron-sys` does), add back the removed `aeron_image_controlled_peek`
   and `aeron_image_set_position` (about 130 lines of C from commit `e3fe1f2`,
   Apache-2.0) compiled against the internal `aeron_image.h`, and wrap them.
   Work: a build script with CMake, bindgen, and a C file; the larger cost is
   carrying a patch against private struct layouts on every Aeron upgrade. It
   cannot sit beside `rusteron-client` in one binary if both link Aeron
   statically (duplicate symbols; **not verified**), so it means writing our
   own safe layer instead of using rusteron.
4. **Pin Aeron 1.52.x** (`rusteron-client` 0.2.5 or `libaeron-sys` 1.52.2),
   which still has the deprecated functions. A dead end: no fixes after
   July 2026, and the media driver version is pinned with it.

A pure Rust peek over the log buffer (as `aeron-rs` does) needs the term
buffer addresses, which the public C API does not expose.

## Recommendation

- Use **`rusteron-client`** for the Aeron transport and
  **`rusteron-media-driver`** (`launch_embedded_guard`) in its tests. It is the
  only binding that is current, maintained, safe at the handle level and
  exposes everything the transport can still use: per-image controlled poll,
  retained images, available/unavailable image handlers, `try_claim` with
  `max_payload_length`, and raw FFI for anything missing.
- **Revise the design's Aeron section** to "In-order handling": handlers for
  one image run in order while holding the buffer, with no read-ahead and no
  copy-out; zero-copy only for single-frame messages. Drop controlled peek and
  set-position: upstream removed them as a footgun, and reinstating them
  (alternative 3) costs a maintained C patch and our own safe layer.
- Before committing to Aeron on Windows, build `rusteron-client` with MSVC
  locally: it is the one requirement nothing upstream tests.

## Not verified

- `rusteron-client`, `libaeron-sys` and `aeron-rs` building on Windows.
- `aeron-rs` working with a current (CnC 0.2.0) media driver.
- Linking a custom Aeron `-sys` crate next to `rusteron-client`.
- In-order handling under load; it follows from the C client and driver
  sources cited, but has not been run.
