# Aster patch ledger: iroh-blobs

This repository is Aster's fork of [n0-computer/iroh-blobs](https://github.com/n0-computer/iroh-blobs). Aster carries the patches listed below on top of upstream releases. Upstream maintainers are welcome to incorporate any of them, in whole or in part, at their discretion.

## Branch and tag model

- `main` is upstream `main` plus one commit: the Aster README preamble and this ledger. Nothing is built from `main`. It is refreshed with `git merge upstream/main` and is never reset or force-pushed. Ledger edits are commits on `main`, never on `upgrade/*`.
- `upgrade/<repo>-v<upstream version>` (for example `upgrade/iroh-v1.4.0`, `upgrade/iroh-blobs-v0.103.1`) is the patched integration line: the upstream release plus the patches in this ledger. A new upstream base always gets a new branch, cut from the upstream release tag; Aster-only fixes and re-pins append to the current branch. Per-minor names (`upgrade/iroh-blobs-v0.103`, `upgrade/salvo-v1.0`, …) are historical. Consumers pin commits on it. Published `upgrade/*` branches and tags are never rewritten; a failed attempt is superseded by new commits and a new version.
- Topic branches carry one change each, are named for the change (for example `feat/read-into`, `security/plumtree-bounds`), are based on the upstream release tag (or, for a patch that builds on another, on that prerequisite patch's commit, which its row names), and are cherry-picked with `git cherry-pick -x` onto the upgrade branch, so every upgrade-branch commit names its source. A topic branch a row names is not rewritten; re-cutting it onto a new upstream base takes a versioned name, `<topic>-v<upstream version>`.
- Version (option E, from 2026-10-25): a release with Aster patches publishes as `major.minor.P` with `P = 1000 * (upstream_patch + 1) + n`, where `n` (1 to 999) counts Aster patch releases on that upstream version (upstream 0.103.1 plus the first is `0.103.2001`), so it never collides with a crates.io release. Canonical rule: `_internal/docs/aster-rpc/261003_fork-pin-upgrade-runbook.md`; `publish-native-stack.py check` enforces it. Versions already published (0.103.12 and earlier) are grandfathered. A re-pin without a code change keeps the version and takes the tag suffix `-p<n>`.
- Tags: `aster-<repo>-v<published version>` (re-pins `aster-<repo>-v<published version>-p<n>`), created only after the Aster consumer trial passes against those exact commits, because tags cannot be moved.
- The fork manifest is `iroh-fork-manifest.toml` in the Aster repository (the only copy).
- Aster does not submit patches upstream; upstream maintainers are welcome to take any patch here.

Historical and current tag schemes in this repository:

- `aster-iroh-blobs-v<version>`, for example `aster-iroh-blobs-v0.101.0`, `aster-iroh-blobs-v0.102.0`, `aster-iroh-blobs-v0.103.10`, `aster-iroh-blobs-v0.103.11` (the first on upstream `v0.103.1`), `aster-iroh-blobs-v0.103.12`.
- `aster-iroh-blobs-v<version>-p<n>`, a later commit at the same crate version, for example `aster-iroh-blobs-v0.103.0-p1`…`-p3`, `aster-iroh-blobs-v0.103.1-p1`, `aster-iroh-blobs-v0.103.5-p1` and `-p2`, `aster-iroh-blobs-v0.103.12-p1` (the recorded ones are patch-block re-pins with no source change).

## Current release

| Field | Value |
|---|---|
| Upstream base | `v0.105.0` (`7a7c410f31`) |
| Integration branch | `upgrade/iroh-blobs-v0.105.0` (cut from `v0.105.0`; `upgrade/iroh-blobs-v0.104.1`, `upgrade/iroh-blobs-v0.103.1` and `upgrade/iroh-blobs-v0.103` are historical) |
| Tag | `aster-iroh-blobs-v0.105.1002-p5` (previous pin `aster-iroh-blobs-v0.105.1002-p4`) |
| Pinned commit | `0e7faf8fc1ca91016a8cdd8bd5fd2c3a5f9c27f6` |
| Crate version | 0.105.1002 (workspace spec `iroh-blobs = "0.105.1002"`) |
| Source repository | `https://forge.emrul.dev/Aster/iroh-blobs.git` |

The fork's own `[patch.crates-io]` (row 5, `9e9ec6f6e`) pins iroh `b010df8a65` (1.5.1001), noq `819373faf` (1.5.1001) and iroh-util `e83da6f8` (0.7.1001-p2), all matching the manifest (`86ef7da0`, the previous `-p1` re-pin, held iroh 1.4.2003, noq 1.4.1002 and iroh-util `f91c1f97`; `da34ac02` held iroh 1.4.2002, noq 1.4.1001 and iroh-util `bfef8edb`). iroh-blobs 0.105.0 requires `irpc = "1.0.0"`, which Aster bridges (one irpc in the graph with iroh-docs). Upstream `v0.104.1` requires iroh-util 0.7.0; `6b4fcfdd` raises the requirement to 0.7.1001 for row 34. The dev-dependency `iroh-mdns-address-lookup` is 0.6 (upstream's), which resolves to the forked iroh, so the graph holds one iroh.

**Re-pin 2026-11-24 (`aster-iroh-blobs-v0.105.1001-p1`, `da0a972e`), supersedes the iroh pin above:** the fork's `[patch.crates-io]` and lock name iroh `b0fac795ec` (Aster iroh 1.5.1002, tag `aster-iroh-v1.5.1002`). iroh 1.5.1002 differs from 1.5.1001 only in manifests: iroh now requires the iroh-relay it ships (iroh ledger row `relay-requirement`). No version change; noq unchanged. Its iroh-util pin stays `e83da6f8`: the util re-pin `489f339d` changes only util's own `[patch.crates-io]`, which Cargo ignores when util is a dependency, so the code built is the same. Aster's `fork_compat` ran the suite on it: 0 failed.

**Re-pin 2026-12-03 (`aster-iroh-blobs-v0.105.1001-p5`, `0d205eaa`), supersedes the pin above:** the fork's `[patch.crates-io]` and lock name iroh `cedd2e0f` (Aster iroh 1.5.1003, tag `aster-iroh-v1.5.1003`), noq `1c5f80cf` (Aster noq 1.5.1002, tag `aster-noq-v1.5.1002`) and iroh-util `1a1ccb97` — the ring-removal wave (defaults on aws-lc-rs). No version change; no source change. `fork_compat` green on it (no crates.io iroh or noq copies in the lock).

**Re-pin 2026-12-05 (`aster-iroh-blobs-v0.105.1002-p1`, `9d44923c0e`), supersedes the pin above:** the patch block and lock name Iroh 1.6.1001 (`354306a447`) and Noq 1.6.1001 (`1f3a09c4a`). The crate version and published source are unchanged. The locked all-features suite passed on macOS 15.5.

**Re-pin 2026-12-10 (`aster-iroh-blobs-v0.105.1002-p2`, `ad43b7378b`), supersedes the pin above:** the branch updates the patch block and lock for the post-quantum key-exchange wave. It uses Iroh 1.6.1002 (`5cef492d14`) and Noq 1.6.1002 (`ce683fc17`). The crate version and published source are unchanged.

**Re-pin 2026-12-14 (`aster-iroh-blobs-v0.105.1002-p3`, `5cb2fa83a3`), supersedes the pin above:** the branch updates the patch block and lock for the iroh 1.7 wave. It uses Iroh 1.7.1001 (`a07353c118`) and Noq 1.7.1001 (`048b53eef1`) and iroh-util `9a318b9397` (`-p10`). The crate version and published source are unchanged. The suite passed (279 passed, 0 failed).

**Re-pin 2026-12-14 (`aster-iroh-blobs-v0.105.1002-p4`, `cae5466dda`), supersedes the pin above:** the branch updates the patch block and lock for the Noq 1.7.1002 release. It uses Iroh 1.7.1001-p1 (`74f41d088a`) and Noq 1.7.1002 (`7f499557a`), and iroh-util 0e701b4f71 (`-p11`). The crate version and published source are unchanged. The suite passed (`cargo test --locked --all-features`: 279 passed, 0 failed).

**Current re-pin (2026-12-15, `aster-iroh-blobs-v0.105.1002-p5`, `0e7faf8fc1`).** The branch updates the patch block and lock for the Noq 1.7.1003 release. It uses Iroh 1.7.1001-p2 (`e0ee9db02f`) and Noq 1.7.1003 (`71a6469cd`), and iroh-util 3fe52ea014 (`-p12`). The crate version and published source are unchanged. The suite passed (`cargo test --locked --all-features`: `cargo test --locked --all-features`: 279 passed, 0 failed, 1 ignored).

Bootstrap pin line for source-tree builds (consumers install a versioned Aster SDK release instead and must not copy this):

```toml
iroh-blobs = { git = "https://forge.emrul.dev/Aster/iroh-blobs.git", rev = "0e7faf8fc1ca91016a8cdd8bd5fd2c3a5f9c27f6" }
```

## Patches

Row numbers are stable patch ids shared across Aster's iroh-family forks (iroh, iroh-blobs, iroh-docs, iroh-gossip, iroh-util, noq), so a commit message that says "row 26" resolves here. This repository's dependency patch block shares number 5 with an unrelated iroh row; it is listed here as 5.

| Id | Topic branch | What | Why / what in Aster depends on it | Commits (topic / upgrade) | Status | Conflict or porting notes |
|---|---|---|---|---|---|---|
| 5 | none recorded (original commit `14a2286e`) | `[patch.crates-io]` entries for the Aster `iroh`, `iroh-base`, `iroh-relay` and `noq` forks (and, since row 34, `iroh-util`), so the crate resolves the same fork stack when built standalone. File: `Cargo.toml`. | Prevents dependency-graph splits when building or testing iroh-blobs outside the Aster repository, which is where fork patches get validated. Aster's own root patch overrides it. | `14a2286e` (original); rc.1 copy `94964e8e`; re-pinned in later waves (see History); on `upgrade/iroh-blobs-v0.103.1`: `f4fb924b`, `6f6b4195` (noq 1.4.1), `63ec9fc4` (noq 1.4.2); on `upgrade/iroh-blobs-v0.104.1`: `7b6bf5cf`; on `upgrade/iroh-blobs-v0.105.0`: `9e9ec6f6e` (iroh 1.5.1001 `b010df8a65`, noq 1.5.1001 `819373faf`, iroh-util `e83da6f8`) | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Low conflict risk. Pin explicit fork revs or tags. Drop stale `ed25519-dalek 3.0.0-pre.6` comments. On 0.105.0 the block also pins iroh-util `e83da6f8` (`aster-iroh-util-v0.7.1001-p2`); `Cargo.lock` was refreshed with named `cargo update -p` only. The trial's lock hunk that downgraded `syn` to 1.0.109 was not carried (the committed lock held source-less path entries; `cargo metadata` filled in the git sources with an 8-line diff). |
| 6 | `fix/iroh-blobs-batch-small-reads` | Adds `Blobs::get_bytes_many_if_complete`, backed by a batched fs-store inline-data read command plus the existing validated export fallback for non-inline complete blobs. Files: `src/api/blobs.rs`, `src/api/proto.rs`, `src/store/fs.rs`, `src/store/fs/meta.rs`, `src/store/fs/meta/proto.rs`, `src/store/mem.rs`, `src/store/readonly_mem.rs`. | `aster_transport_core::CoreDoc::read_entry_contents_if_complete` exposes it to portal-cas; `Manifest::read_snapshot` reads all object/link value blobs with two batch calls instead of one status plus one read per entry. | `a0cbdd15` (rc.1, on `upgrade/iroh-blobs-v0.102`); carried forward since (`cb90ffe4` on `upgrade/iroh-blobs-v0.103`, `6174d23d` on `upgrade/iroh-blobs-v0.103.1`); on `upgrade/iroh-blobs-v0.104.1`: `6ad43ccc`; on `upgrade/iroh-blobs-v0.105.0`: `7fc131c74` (`-x` chain from `a0cbdd15`) | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Medium conflict risk around the blob store request enum and the fs/meta actor command enums. Preserve response ordering, missing/partial as `None`, inline hash verification, and fallback through `get_bytes` for non-inline complete blobs. Test: `cargo test -p iroh-blobs test_get_bytes_many_if_complete`. v0.105.0: conflict resolved (import lists; `ReadOnlyCommand::ListTags` removed upstream; `parent_span()` now returns `&Span`). Upstream #341 (the store no longer answers `Hash::EMPTY`) made this row incomplete: see rows `empty-hash-client` and `status-many-length`. |
| 7 | `fix/iroh-blobs-batch-status` | Adds `Blobs::status_many`, with batched store-actor status handling for the fs, mem and readonly-mem stores. Same files as row 6. | The iroh-docs `LiveActor` uses it to batch local completeness checks while scheduling many content downloads from a RemoteInsert burst (iroh-docs row 15). | `e20ff029` (rc.1); `60d098c9` on `upgrade/iroh-blobs-v0.103`, `c7c3e6c8` on `upgrade/iroh-blobs-v0.103.1`; on `upgrade/iroh-blobs-v0.104.1`: `1cbecb8b`; on `upgrade/iroh-blobs-v0.105.0`: `76a565e2a` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Medium conflict risk, same enums as row 6. Preserve response ordering and exact single-`status` semantics for complete, partial and missing blobs. Test: `cargo test -p iroh-blobs test_status_many`. v0.105.0: resolved together with row 6. Its `status_many` is the function row `status-many-length` hardens. |
| 8 | `feat/multifetch` (based on `v0.103.0`) | Makes download progress observable. Root fetch in `Split` mode reports through the real sink instead of `Drain`, minus its legacy `Progress` offsets (`RootProgressFilter`), because split mode runs two independent counters and forwarding both made the offset go backwards (e.g. `[384, 1, 2, …]`). The split fan-in is drained after the futures stream ends (previously a fast final child lost its `PartComplete`). `TryProvider` moves after the `local.is_complete()` early return, so an already-resident request is not reported as an attempt. New additive `DownloadProgressItem::BytesTransferred(u64)` gives a per-attempt total of successfully decoded payload bytes (`Progress` is a cumulative offset that includes local bytes and is re-based per child, so it cannot be summed). Provider ordering, failover, resumption and split scheduling are unchanged. Files: `src/api/downloader.rs`, `src/util.rs`. | `aster_transport_core::CoreBlobsClient::run_download` folds the stream into `CoreFetchReport`, which `aster::Blobs::download_hash_from` / `download_hash_to_store_from` / `download_collection_from` expose to portal-sync for topology-aware provider ranking. | `adab99f1`..`02d6a2e3` / `a2e15663`..`7e0da6f7` (released as 0.103.1; earlier multifetch work as 0.103.0); on `upgrade/iroh-blobs-v0.103.1`: `031b0902`, `71588096`, `05683aec`; on `upgrade/iroh-blobs-v0.104.1`: `aa961dbd`, `ee6f4fcb`, `4a29bbcf`; on `upgrade/iroh-blobs-v0.105.0`: `071c43b24`, `d7e672c41`, `9e97ffc16` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Medium conflict risk in `execute_get` and `handle_download_split_impl`. Preserve `Progress` monotonicity in split mode; `BytesTransferred` comes from the returned `Stats::payload_bytes_read` on success and from the last raw sink value on failure. The statement order of `pool.get_or_connect` and the local scan is inert (`get_or_connect` is an `async fn`, so nothing happens until awaited); it is left as upstream has it and no overlap is claimed. Six tests in `api::downloader::tests` pin each behaviour. `BytesTransferred` is a transfer metric (the sum of what each attempt decoded), not a content size. Its shape changed in row 35. v0.105.0: carried. |
| 23 | `fix/gc-sweep-custody-v0.104.1` (tips `a3d273c2`, `4cf7cafd`, `fd01d7e0`, `459a76ea`, stacked on `839e008e` (row 86) on `v0.104.1`); 0.103: `fix/gc-sweep-custody` (tip `64b1631c3e`, on `v0.103.0`; backfilled) | Four stacked GC fixes: (1) a tag created after the sweep's mark joins the in-flight sweep's delete-time protection (the DeleteBlobs dispatch filters live temp tags in the actor, linearizing tag creation against the sweep); (2) HashSeq custody protects the children too, via `AddProtected`; (3) an unenumerable HashSeq claim poisons the in-flight sweep (`Protection::sweep_poisoned`) instead of letting it delete members nobody can enumerate; (4) every collection root is traversed, novel hash or not. Files: `src/store/gc.rs`, `src/store/fs.rs`, `src/store/fs/meta.rs` (+`/proto`), `src/api/{blobs,proto,tags}.rs`, `src/util/temp_tag.rs`, `src/store/{mem,readonly_mem}.rs`. | portal-sync's retention tags and `gc_run_once` cadence exercise exactly these windows; the K-matrix dedupe-untag and blob-retention scenarios are the downstream regressions. | `64b1631c3e` / `188c4555`..`bf21d4fe`; released as 0.103.2–0.103.5; on `upgrade/iroh-blobs-v0.103.1`: `d3a95af3`, `e9c10b67`, `2c625b8e`, `268f23c5` (`-x` of the 0.103 commits, so they carry their 0.103.2–0.103.5 version bumps); on `upgrade/iroh-blobs-v0.104.1`: `5a5116b3`, `1f85dfa9`, `390b008b`, `ab183a7c`; on `upgrade/iroh-blobs-v0.105.0`: `da5b0cae3`, `af3067888`, `a2d75030f`, `12ce77008` (tests) | re-cut (fixes 1–3); fix 4 upstreamed, its tests carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Medium conflict risk against rows 6 and 7 (shared import lists and command enums in `fs/meta`). The four commits are textually interdependent in `store/gc.rs` and `fs/meta.rs`: port as a unit, in order. The topic branch was reconstructed after release, so its `(cherry picked from …)` trailers point at the upgrade-branch commits (inverted provenance; see History). 12 GC tests (`store::gc::tests`, mem and fs) pin all four behaviours. `cargo fmt --check` reports existing drift in this GC code. | **0.104 port (2026-11-09):** fix 4's code is upstream #317 (`49f55734`), so `ab183a7c` carries only its tests. Fixes 1–3 are re-cut onto upstream's overlapping GC work: #240 (`12604ba1`, the protect callback runs after the mark phase, so `gc_run_once` takes it), #248 (`ecdcef56`, temp tags listed before named tags), #275 (`10fec96d`, hash sequences read lazily, so the custody expansion reads children through the lazy reader) and #324 (`fcee2a4d`, the mem store protects blobs written during a run). Known gaps, present in 0.103 too, not regressions, left for a later wave: `Batch::temp_tag` / `Tags::temp_tag` create the temp tag before `expand_custody` protects the children, so a sweep's delete batch landing in that gap can still take a hash-seq child; and `expand_custody`'s raw case sends an `add_protected` RPC that fix 1 already covers (one extra actor round trip per raw tag). v0.105.0: resolved (upstream renamed `protected` to `protection` and removed the `ListTags` handler); the four commits replayed as a unit.
| 26 | `fix/provider-stall-failover` (tip `47cab4d6`, stacked on `feat/multifetch`) | Adds `DownloadRequest::provider_idle_timeout` (`with_provider_idle_timeout`). `execute_get` only failed over when an attempt errored; a provider that accepts a request and then stops sending never errors, because iroh's default QUIC keep-alive keeps the connection alive, so one stalled provider blocked every provider after it. With the timeout set, each attempt runs under a stall guard whose clock restarts on every payload `Progress` and covers the whole attempt (stream open, first chunk, last chunk). A stalled attempt reports `BytesTransferred` + `ProviderFailed` exactly like a failed one, and the next provider is asked only for `local.missing()`. Default `None` keeps upstream behaviour. File: `src/api/downloader.rs`. | `aster_transport_core` ordered fetch (`download_hash_from` and friends) sets it, so a stalled provider no longer pins portal-sync's fetch until its whole-call timeout, which also made Portal blame the wrong provider (portal-sync fetch-locality request R4). | `47cab4d6` / `2938c882`; released as 0.103.6 at `8fa6fea6`; on `upgrade/iroh-blobs-v0.103.1`: `032d6d98`. Stall-clock fix: topic `fix/stall-guard-local-work` `eae1aada` (based on row 35's `016fb4b3`) / `97d86c31`, released as 0.103.12 at `5e1f4a6f`; on `upgrade/iroh-blobs-v0.104.1`: `ae12dcb0`; stall clock `5153b66e`; on `upgrade/iroh-blobs-v0.105.0`: `90abc2cdd`, `5d8c744f6` (stall clock) | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Low–medium conflict risk in `execute_get` (shares the attempt-byte counter with row 8, hence stacked). Threaded through the plain path, `split_request`'s root fetch and every split child. Adding a pub field breaks struct-literal construction; every in-tree and Aster caller uses `DownloadRequest::new`. Three tests: the default blocks on a stalled lead, and plain and split modes fail over with a 500 ms idle timeout; disabling the guard fails both fail-over tests. Since 0.103.12 the clock (`StallClock`) runs only while the attempt waits on the provider: `execute_get_sink` stops it while it opens the store import, hands an item to the progress sink and the store, reads a collection root back, and from a blob's last payload byte until the store has committed it, and restarts it when each wait ends. Before, a store still committing the last items (or applying backpressure), or a consumer that stopped draining progress, counted as provider idle, so a provider that had delivered everything could be failed; on a loaded host that made `downloader_idle_timeout_fails_over_from_a_stalled_provider` fail about one lib run in five (holder delivered all 1 MiB, last progress at 800 ms, guard fired at 1302 ms). Tests `stall_clock_stops_during_local_work` and `downloader_idle_timeout_waits_for_a_slow_progress_consumer` fail when local waits do not stop the clock. Under far heavier load (each test's current-thread runtime starved by burners plus parallel suites) the 500 ms tests can still fail because the in-process holder itself delivers nothing for 500 ms or its dial times out; that is the tests' budget, not this row. v0.105.0: carried. |
| 28 | `feat/zstd-transport` (tip `7330ac18`, stacked on `fix/provider-stall-failover`) | Adds stream transforms (until 0.103 it also carried a port of upstream's `Downloader::builder`, #283, now upstream). `transport::StreamTransform` wraps both halves of every stream. `TransformedBlobsProtocol` serves the unmodified provider on a derived ALPN with the same `EventSender` (`provider::handle_connection_with_transform`); its `shutdown` leaves the store to the plain handler. `DownloaderBuilder::stream_transform` wraps every downloader attempt, so the ordered walk, local-aware resume, stall guard and progress attribution are unchanged. `DownloaderBuilder::plain_fallback(ttl)` retries a provider on `crate::ALPN` when its handshake fails with TLS alert 120 (`no_application_protocol`), emits the new `DownloadProgressItem::PlainFallback { id, cached }`, and remembers the refusal for `ttl`. Feature `zstd` (off by default; `zstd` 0.14 with `default-features = false`, so zstd-sys) adds `ZstdTransform` on `ZSTD_ALPN` = `/iroh-bytes/4+zstd/1`: level 3 by default, clamped to 1..=19, frame checksums, receiver window capped at 2^23. Every `SendStream::sync` ends a frame. A stream that ends inside a frame, or is not zstd, fails with `InvalidData` and is counted in `ZstdStats::decode_errors`. Observe updates now `sync` after each item (a no-op on plain streams). Files: `src/api/downloader.rs`, `src/transport.rs`, `src/transport/zstd.rs`, `src/provider.rs`, `src/lib.rs`, `Cargo.toml`. | portal-sync request `2026-08-22-iroh-blobs-transport-compression`: compress Portal's text-heavy content fetches without giving up Aster's ordered multi-provider fetch. Measured on the crate's own sources: 4.53x (77.9% saved) at level 3. | `6bd5f2b0` + `7330ac18` / `e9b8e986` + `175f98a7`; released as 0.103.8 at `4971183c`; on `upgrade/iroh-blobs-v0.103.1`: `f82dce8b` + `36dda67d`; on `upgrade/iroh-blobs-v0.104.1`: `c54f9db5` (the zstd half; the #283 half is upstream `1ff1585a`, released in v0.104.0); on `upgrade/iroh-blobs-v0.105.0`: `1218b5813` (the zstd half) | carried (zstd half); #283 half upstreamed; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | The default `Downloader` is byte-for-byte upstream on the wire (same ALPN, same streams, same attempt path). Adding a `DownloadProgressItem` variant breaks exhaustive matches; Aster's `FetchAccumulator` is the known one. Collapse the #283 part when an upstream release contains it. The transform API and the zstd framing (one frame per `sync`) are Aster's own; renaming `ZSTD_ALPN` is a wire break. Tests: 6 codec tests and 8 downloader tests in `transport::zstd::tests` (round trip, partial resume, ordered fail-over attribution, fresh and cached fallback, no fallback, local short-circuit, stall fail-over, garbage and truncated providers that fail over without completing the blob), plus an ignored throughput measurement. Ignoring the transform, removing the fallback, not ending frames on `sync`, or reading a mid-frame end as clean each fail them. v0.105.0: carried; `Cargo.lock` only. |
| 34 | `fix/downloader-lost-connection` (tip `826c6bd2`, stacked on `feat/zstd-transport`) | With `provider_idle_timeout` set, the stall guard also records `conn.stats().udp_rx.datagrams` before the request; if it has not moved after `silence_bound` (4 × the slowest path RTT, at least 1 s, at most the idle timeout) the attempt is `Abandoned::Silent`. A silent attempt, or one whose connection closed by `Reset`/`TimedOut`/`LocallyClosed`, is lost: the downloader retires the connection (`ConnectionPool::retire`, primary or plain-fallback pool) and retries the same provider once on a fresh connection before moving on; each try emits `TryProvider`, the failed one `ProviderFailed`. Requires iroh-util 0.6.3 (iroh-util row 33). The upgrade-branch commit also re-pins the fork's patch block to iroh `a4a9a76b` / noq `e75f3a55` (1.3.2) and iroh-util `6c42d23`. No idle timeout, no change. Files: `src/api/downloader.rs`, `Cargo.toml`, `Cargo.lock`. | Root cause 3 of the Aster restart/reconnect investigation (Aster repository, `docs/_internal/investigations/2026-10-15-restart-reconnect.md`): after a restart on a new port nothing resets the old connection, so the pool handed it out until QUIC's 30 s idle timeout. Loopback probe, new port: blob recovery 31.1–32.0 s → 1.1–1.6 s from kill. A same-port reset is now also retried within the same fetch. | `d38d5053` + `826c6bd2` / `21dce20e` + `e1cb0b07`; released as 0.103.9 at `094bdd2f`; on `upgrade/iroh-blobs-v0.103.1`: `15d47bdb` (the iroh-util 0.6.3 requirement only; the stack re-pin is row 5's `f4fb924b`) + `e5797e59`; on `upgrade/iroh-blobs-v0.104.1`: `d8c9054c` + `6b4fcfdd` (requires iroh-util 0.7.1001, whose row 33 re-cut keeps `ConnectionPool::retire`'s signature); on `upgrade/iroh-blobs-v0.105.0`: `1203911d8` (iroh-util 0.7.1001 requirement), `b46a96c58` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | **Aster's own; no upstream equivalent (checked 2026-10-15): n0-computer/iroh-blobs #141, #185, #213, #224, #226, #227, #229, #283 and n0-computer/iroh-util #1–#19.** Medium conflict risk in `execute_get` (loop restructured for the retry; rows 26 and 28 touch the same function); `Dialed` gains a `pool` field. Heuristic risk: a healthy connection on which nothing at all arrives for the bound (every stream blocked, keep-alive not yet due) is retired and redialed once. Tests: `downloader_recovers_from_a_provider_restarted_on_a_new_port` (provider killed by runtime shutdown, back on a new port with the same key; fetch 1.01–1.02 s, tried [p, p], failed [p]); the 0.103.8 downloader stalls 10.0 s and fails; without retire + retry it fails at 1 s. The existing stall fail-over tests (plain, split, zstd) still treat the live stalling provider as stalled. lib 129 (3 ignored) + integration 23; clippy `--all-features --all-targets -D warnings` clean; `downloader.rs` fmt clean (existing fmt drift in GC files untouched). v0.105.0: carried. |
| 35 | `feat/attempt-transfer-stats` (tip `016fb4b3`, stacked on `fix/downloader-lost-connection`) | `DownloadProgressItem::BytesTransferred(u64)` becomes `BytesTransferred { id, request, bytes, wire_bytes }`: the attempt's provider and request, its payload, and `wire_bytes`, what its streams received before the stream transform decoded them (`None` over plain streams); emitted when either figure is non-zero. `TryProvider` gains `stats: AttemptStats` (`#[serde(skip)]`), the attempt's live counters (`payload_bytes()`, `wire_bytes()`, `transform_tally()`), updated as the attempt runs, so a consumer that stopped reading the stream (a cancelled download) still sees what an unfinished attempt received. `StreamTransform` gains `send_stream_tallied` / `recv_stream_tallied` (defaults ignore the tally), `TransformedConnection::with_tally`, and `transport::StreamTally`; the downloader passes each transformed attempt its own tally. `ZstdSendStream` / `ZstdRecvStream::with_tally` count into it as well as the shared `ZstdStats`, so node-wide counters are unchanged. Files: `src/api/downloader.rs`, `src/transport.rs`, `src/transport/zstd.rs`. | portal-sync request `2026-10-16-aster-transfer-metrics` M3 and per-peer fetched wire bytes (M1): `aster_transport_core`'s `FetchAccumulator` credits payload and zstd wire bytes per provider (`ProviderOutcome::bytes_transferred()` / `wire_bytes()`), exact under split and failover and in a tracker report taken after cancellation; `BlobMeter` credits per-peer `fetched_wire_bytes` / `fetched_plain_bytes`. Before, `BytesTransferred` went to whichever provider was announced last, and the fetch side's one shared zstd transform could not split wire bytes by provider. | `016fb4b3` / `35eb0f03`; released as 0.103.10 at `bcd00bb2`; on `upgrade/iroh-blobs-v0.103.1`: `7e10ccba`; on `upgrade/iroh-blobs-v0.104.1`: `32384620`; on `upgrade/iroh-blobs-v0.105.0`: `b77280e5a` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | **Aster's own; no upstream equivalent (checked 2026-10-16): upstream `main` (`1ff1585a`) has no `BytesTransferred` (row 8) and no stream transforms (row 28); issues/PRs searched for per-provider or per-attempt download bytes and transform counters: #4 (multi-provider fan-in, open), #147 (stream type abstraction), #225, #232, #250, #270, #271–#290; none adds attempt counters.** Breaking API in a patch release: `BytesTransferred` is a struct variant and `TryProvider` has a third field, so exhaustive matches and struct-literal patterns break; Aster's `FetchAccumulator` and `BlobMeter` are the known consumers. `AttemptStats` reads zero across an rpc boundary. Medium conflict risk in `execute_get` (rows 8, 26, 28, 34) and the zstd stream structs; low in `transport.rs` (default trait methods). Tests: `downloader_split_credits_bytes_per_provider` (three children; root and child 0 from a half holder, children 1–2 from the full one; exact bytes per provider; every `BytesTransferred` names its own attempt), `downloader_credits_a_provider_that_dies_mid_transfer` (throttled provider shut down after part of the blob is stored; both credited, summing to the blob), `downloader_attempt_stats_survive_a_cancelled_download` (download dropped mid-attempt; live payload > 0, ≥ stored, no `BytesTransferred`, no wire bytes), `zstd_wire_bytes_are_attributed_per_provider` (dying zstd provider then holder: wire < payload for each, wire sum = node-wide `ZstdStats::wire_bytes_read`; a plain fallback reports `None`), `zstd_attempt_stats_survive_a_cancelled_download` (live wire < live payload, = node-wide). `downloader_counts_bytes_from_a_partial_provider` also checks per-provider credit and live counters. Ablations: not tallying zstd streams fails both zstd tests; not updating the live counter fails the cancellation tests and the dies-mid-transfer test. lib 134 (3 ignored) + integration 6 with `--all-features`; clippy `--all-targets -D warnings` with and without `--all-features`; touched files fmt clean. v0.105.0: carried. |
| 38 | none of its own: carried on `fix/iroh-blobs-batch-small-reads` (original `8707ffa4`, rc.1; backfilled 2026-10-21) | Re-exports `gc_run_once` from `iroh_blobs::store`, next to `GcConfig`, `ProtectCb` and `ProtectOutcome`, so an embedder can run one synchronous GC pass. One line. File: `src/store/mod.rs`. | `aster_transport_core` imports it (`core/src/lib.rs`, `use iroh_blobs::store::{gc_run_once as blobs_gc_run_once, …}`) for the manual GC sweep that portal-sync's retention tests and `gc_run_once` cadence drive (row 23). | `8707ffa4` / `45056b3a` (in 0.103.0); on `upgrade/iroh-blobs-v0.103.1`: `e698ced3` (`-x` of both); on `upgrade/iroh-blobs-v0.104.1`: `cf1126fd`; on `upgrade/iroh-blobs-v0.105.0`: `97d705a24` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Trivial conflict risk (one `pub use` line). Missing from this ledger until 2026-10-21, though carried since the rc.1 port. Drop the row if upstream exports `gc_run_once`. Since 0.104 `gc_run_once` takes a third argument, the protect callback, which it calls after the mark phase (upstream #240); Aster passes it (or `None` where the live set is already seeded). v0.105.0: carried. |
| 39 | none recorded (`48671037`, `55cd02e3`; on `upgrade/iroh-blobs-v0.104.1`: `e5832795`, `a0eaea11`) | A get-many download runs over one stream per provider attempt. The downloader ran a `GetManyRequest` with `SplitStrategy::None` as one stream per hash; `execute_get_many` now asks each provider, in order, for what is still missing of every blob it has not yet answered for, over one stream (plain or transformed). `Remote::execute_get_many_children` reports each child as it starts and once it is stored; the downloader turns that into per-blob `TryProvider`, `BytesTransferred` (stream wire bytes split at child boundaries) and `PartComplete`, keyed by one `GetRequest` per hash. A provider that lacks a blob resets the stream at it, which discards blobs sent but not yet read, so the blobs stored before a reset count as answered and the rest are asked again; an attempt that stored nothing is followed by a plain single-blob get, which names the failure and which providers predating this row serve; a blob failed alone goes to the next provider. Attempts per provider are bounded by twice the blobs. `start_get_many_on` runs on any stream pair. The provider's get-many reply and the receiver's request are synced, as the single get already was, so a stream transform (zstd) flushes them. The upstream `downloader_get_many_smoke` test, `#[ignore = "todo"]`, now runs. Tests: `downloader_get_many_uses_one_stream_per_provider` (one get-many request, no single gets, per-blob events in order), `downloader_get_many_fails_over_per_blob_in_provider_order`, `zstd_get_many_completes_every_blob` (per-blob payload and wire bytes sum to the stream's). Asked for by portal-sync (§P). On `upgrade/iroh-blobs-v0.105.0`: `1778b0bb0` and `ad1aa3840`; v0.105.0: resolved (`Actor::new` now takes `(.., syncs_files, cache_size)`). |
| 40 | none recorded (`48671037`; on `upgrade/iroh-blobs-v0.104.1`: `e5832795`) | `Options::meta_cache_size: Option<usize>` sets the metadata database's redb page cache (default `None`, redb's 1 GiB). A new public field: struct-literal `Options` construction must add it. Test: `test_meta_cache_size_store_round_trips`. Asked for by portal-sync (§O). On `upgrade/iroh-blobs-v0.105.0`: `1778b0bb0`; v0.105.0: resolved with row 39 (`Actor::new(.., syncs_files, cache_size)`). |
| 75 | none recorded (`832bccea`, `5ea93341`, `130c7429`; on `upgrade/iroh-blobs-v0.104.1`: `ca84d328`, `8896ac09`) | The metadata actor group-commits durability waiters: a `SyncDb` joins the open write transaction instead of ending it, the actor drains only what is already queued once a waiter exists, commits, then answers every waiter (a lone writer still commits at once). Until 0.104, write transactions were also timed by `max_write_duration` here (`832bccea`); that part is upstream #285 (`dda1d5e2`, released in v0.104.0). `max_write_batch` defaults to 10000 (was 1000). Files: `src/store/fs/meta.rs`, `src/store/fs/meta/proto.rs`, `src/store/fs/util.rs`, `src/store/fs/options.rs`. Tests: `queued_syncs_share_one_commit`, `lone_sync_does_not_wait_for_timer`, `batch_cap_splits_commits`, `test_sync_db_makes_writes_durable`, `test_concurrent_writers_sync_db`. | Bytes written per small blob under concurrent durable writers (portal-sync, aster-request §M(4)): 8 writers at batch 128 went from 10.6 to 9.1 KB/blob. | carried (group commit, batch default); `max_write_duration` part upstreamed | A failed commit now answers every waiter with the error (before, sync callers saw a dropped channel). On `upgrade/iroh-blobs-v0.105.0`: `7f99cca97` (batch default), `721153406` (group commit); the `small-blob-writes` example `e5bf0dd4a`, `2f8264eb7`, `9c5493ab6`. v0.105.0: carried. Pre-tag check (owner requirement), Linux ext4 on NVMe, release, 300000 blobs of 256 B, batch 128, six runs each alternating old pin `86ef7da0` and new head: bytes written per small blob unchanged, 7.88 KB source and receiver at both (differences 0.1 percent or less); wall time means 54.5 s and 56.0 s, ranges overlapping on a shared host, so upstream's 0.105 fsync changes and the Aster patches do not cost writes in this workload. A macOS run (wall time and allocated size only) showed no systematic regression. |
| 76 | none recorded (`94e1229b`; on `upgrade/iroh-blobs-v0.104.1`: `768f507b`) | Schema `blobs-1`: one row per blob holding the postcard `EntryState<()>` header (byte-identical to `blobs-0` values) plus any inline data and inline outboard as a trailer; `inline-data-0` and `inline-outboard-0` are gone. `Actor::new` migrates a legacy store in resumable chunks (20,000 rows or 16 MiB per write transaction; each chunk inserts into `blobs-1` and removes the same keys from the three legacy tables; the last drops them). Files: `src/store/fs/meta/row.rs`, `src/store/fs/meta/migrate.rs`, `src/store/fs/meta.rs`, `src/store/fs/meta/tables.rs`, `src/store/fs/entry_state.rs`. | Each small-blob insert dirtied a random leaf in two hash-keyed tables; one row halves that: 256 B blobs write 39% fewer bytes (12.8 to 7.8 KB/blob), 8 KiB blobs 16% fewer. A 1M-blob store migrates in about 6 s. | carried | One-way: older code cannot open a migrated store. Porting: keep the legacy `Value` impl in `migrate.rs` while any store may still hold `blobs-0`. On `upgrade/iroh-blobs-v0.105.0`: `8d2b35efc` (with the migration listing test `78ca8d9cd`). v0.105.0: API moved: upstream added `meta/recovery.rs` and `meta/run.rs` (crash-consistency options, boot-id recorded in a new `meta-0` table); the row was ported onto the merged `blobs-1` row, and `migrate::migrate` runs before upstream's run/recovery record. Test `migrate::tests::legacy_store_reads_back` now lists the empty hash. |
| 79 | none recorded (`275c207e`) | Requires zstd 0.14.3 (was `0.14`). zstd 0.14.3 requires zstd-safe 8.2.0 and zstd-sys 2.1.2, so no consumer resolves a release with the 2026-10-16 advisories (RUSTSEC-2026-0391, 0395-0406, 0410). File: `Cargo.toml`. | Requested by aster-idp; Aster's `aster_transport_core` carries the same floor. | `275c207e`; on `upgrade/iroh-blobs-v0.104.1`: `390d972d`; on `upgrade/iroh-blobs-v0.105.0`: `dfb371371` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | Drop when upstream requires zstd 0.14.3 or later. v0.105.0: carried. |
| 82 | none recorded (`3208a99e`) | redb 4.5.0 (was 4.1.0): fixes to crash recovery that could roll back or corrupt durable commits (4.2, 4.3), mid-commit error hardening, and bounded page-cache memory under writes (4.4). Same in iroh-docs. File: `Cargo.toml`. | Durability. `examples/small-blob-writes.rs` at 300k 256 B blobs, batch 128: 7.85 vs 7.87 KB written per blob, allocated file size equal (redb 4.5 reserves more apparent size). | `3208a99e`; on `upgrade/iroh-blobs-v0.104.1`: `22a96b16`; on `upgrade/iroh-blobs-v0.105.0`: `907a11f9a` | carried; carried onto 0.105.1001 (`aster-iroh-blobs-v0.105.1001`) | None. v0.105.0: carried. |
| `empty-hash-client` | `fix/batch-reads-empty-hash-v0.105.0` (tip `224476a5`, based on the row 7 commit `76a565e2`, because it edits code from rows 6 and 7) | `get_bytes_many_if_complete` and `status_many` filter `Hash::EMPTY` from the request, answer it locally (`Some(empty)`, `Complete { size: 0 }`), send nothing when only the empty hash is asked, and keep the order and repeats of the request. Files: `src/api/blobs.rs`, `src/store/fs/meta/migrate.rs`, tests. | Upstream #341 (v0.105.0) stopped answering `Hash::EMPTY` in the stores, so rows 6 and 7 returned errors for batch reads that include the empty hash. Aster's `docs_batch_read` (iroh-docs entries of zero length, which hash to `Hash::EMPTY`) caught it in the trial. | `05baf25cd` (the fix and regression test), `dc28ff9e5` (more tests), `78ca8d9cd` (migration listing test), `ed663eafa` (no-rpc build fix), on `upgrade/iroh-blobs-v0.105.0` (`-x` of `d0d9314fd` and the topic commits) | new in 0.105.1001 | Tests `empty_hash_in_batch_reads_{mem,fs}`: 2 of 2 fail without the fix, 2 of 2 pass with it. Review fixtures: `empty_hash_among_other_blobs_{mem,fs}` (repeated EMPTY among real hashes, a partial blob, a 64 KiB blob not inlined, a missing hash, a bounded non-zero range `10..20` of the empty blob), `empty_hash_only_batches_send_no_request` (counts commands reaching the store: 0), `get_bytes_many_if_complete_checks_the_response_length`, `status_many_answers_every_hash_once`. **B3:** `src/store/fs/meta.rs` keeps its raw EMPTY special case; the client no longer reaches it, it is harmless and stays for direct-command compatibility. Drop when upstream answers the empty hash in the store again or in its own batch-read client. |
| `status-many-length` | `fix/batch-reads-empty-hash-v0.105.0` (same branch) | `status_many` checks that the response has exactly as many answers as hashes asked. Before, `src/api/blobs.rs` padded a short response with `NotFound` and dropped extra answers silently, while byte reads already checked the length. A mismatch is now an error (`irpc` `SenderClosed`, with a `tracing::warn!` carrying the two counts). File: `src/api/blobs.rs`. | Found by the independent review of row `empty-hash-client` (B2): a store that miscounts must not turn into false `NotFound`s that callers treat as missing blobs. | `d24d40535` (`-x` of `f342dc36`), the no-rpc build fix `ed663eafa` (`-x` of `224476a5`), on `upgrade/iroh-blobs-v0.105.0` | new in 0.105.1001 | Failing first (tests only, `8c2c6f85`): `status_many_rejects_a_short_response` and `status_many_rejects_a_long_response` failed with "a short/long response must be an error", using a store fixture (`Store::from_client` over an actor answering with delta entries); after `f342dc36` 10 passed, 0 failed. The first fix built the error with `irpc::channel::oneshot::RecvError::from(io::Error)`, which exists only with irpc's `rpc` feature, so `cargo check --no-default-features` failed (E0308) where the all-features tests could not see it; `224476a5` uses `SenderClosed` through `n0_error::e!` and passes. The error text is therefore "Sender closed"; `status_many`'s signature (`irpc::Result`) is unchanged. A later cleanup could return `RequestResult` as `get_bytes_many_if_complete` does (an API change, not done). Drop when upstream checks the length. |

Bookkeeping and documentation commits (not needed at runtime):

| Commits | Files | Purpose | Status |
|---|---|---|---|
| `39ad2947` (rc.1) | `.gitignore` | Ignores local `docs/aster/` internal notes. | Recorded in the rc.1 stack; current status not recorded. Optional. |
| `c23a66ac` (rc.1) | `Cargo.lock` | Resolves the Aster iroh/noq fork crates. Regenerated each wave. | carried in spirit (regenerated, not cherry-picked). |
| `ede454c7` | `README.md` | Aster fork overview and contribution table. | Replaced by the `main` README preamble under the current model; if reused, refresh PR statuses. |

### Upstreamed or dropped

Absorbed by upstream in the 0.105 port (2026-11-24, 0.105.1001):

| Id | What | Upstream | Notes |
|---|---|---|---|
| 86 | `tests/` `gc_temp_to_named_handover` passes the third, protect argument to `gc_run_once` (upstream v0.104.1's test build did not compile). Commits: `839e008e` / `3c8d8dd5` on `upgrade/iroh-blobs-v0.104.1`. | #340 | upstreamed: released in v0.105.0, dropped from the stack. |

Absorbed by upstream in the 0.104 port (2026-11-09, 0.104.2001):

| Id | What | Upstream | Notes |
|---|---|---|---|
| 27 | The `fs-store` feature enables `tokio/rt-multi-thread` (topic `fix/fs-store-tokio-features` `8c0117e0` / `b28c5260`, released as 0.103.7; on `upgrade/iroh-blobs-v0.103.1`: `4277ccab`). | `ca70e39d` (#272) | upstreamed: v0.104 declares it. |
| 28 (part) | Port of upstream's `Downloader::builder` (#283; `6bd5f2b0` / `f82dce8b`). | `1ff1585a` (#283) | upstreamed in v0.104.0; the zstd half of row 28 stays. |
| 75 (part) | Write transactions timed by `max_write_duration` (`832bccea`). | `dda1d5e2` (#285) | upstreamed; group commit and the 10000 batch default stay. |
| 23 (fix 4) | Every collection root is traversed, novel hash or not. | `49f55734` (#317) | upstreamed; the tests stay on `ab183a7c`. |

Earlier: not carried onto `upgrade/iroh-blobs-v0.103.1`: the GC docs commits `758d4eeb`, `3e24fdc5`, `23e90ac1` (`docs/upstream-iroh-blobs-hashseq-gc-repro.md`, the upstream HashSeq repro write-up; they stay on `upgrade/iroh-blobs-v0.103`), `.gitignore` `b9f5c5f4`, and the superseded 0.103 re-pin and release commits. 

### Closed security-review branches

These topic branches came from an April 2026 security review. The fixes from that review that held up were merged upstream, so these branches are not carried on the upgrade branch. They are kept for reference.

| Branch |
|---|
| `security/error-handling-cleanup` |
| `security/file-import-safety` |
| `security/protocol-input-validation` |
| `security/store-robustness` |

## Porting to a new upstream release

Order across the iroh family: noq, then iroh, then the satellites in the Aster publisher's order: iroh-util, iroh-gossip, this repository, iroh-docs. Row 34 needs iroh-util's `ConnectionPool::retire`, and iroh-docs pins this fork, so publish iroh-blobs before iroh-docs.

Find the latest upstream release with `git tag --sort=-v:refname | grep -vE 'aster|archive'`; `--sort=-creatordate` lists `v0.97.1` first here. Before touching branches, read the upstream changelog and the commit range from `v0.103.0` to the target (e.g. `git log --oneline v0.101.0..v0.102.0` and `git diff --stat` in the rc.1 port), and decide for each row: keep, drop because upstream absorbed it, or rewrite. Since 0.104 the #283 builder (row 28) and `tokio/rt-multi-thread` (row 27) are upstream; check whether upstream exports `gc_run_once` (row 38) and fixes the `gc_temp_to_named_handover` call (row 86).

Reapply order on the new base:

1. Row 5 (patch block, re-pointed at the new noq/iroh/iroh-util fork revs), then regenerate `Cargo.lock`. If the lock keeps a second, crates.io iroh, name the old one: `cargo update -p iroh@<old> --precise <new>` (1.4.0 wave: `iroh@1.1.0 --precise 1.4.0`).
2. Rows 6 and 7 (batch API).
3. Row 38 (`gc_run_once` export). Row 86 (test-build fix) is upstream since v0.105.0.
4. Row 23 (GC sweep custody), as a unit, in order, from `fix/gc-sweep-custody-v0.104.1`. Its 0.103 commits carried the 0.103.2–0.103.5 bumps, so the release commit sets the version explicitly.
5. The stacked downloader line, in order: row 8 (`feat/multifetch`) → row 26 (`fix/provider-stall-failover`) → row 28 (`feat/zstd-transport`) → row 34 (`fix/downloader-lost-connection`; first raise the iroh-util requirement to the Aster iroh-util that carries iroh-util row 33, 0.7.1001 since 0.104) → row 35 (`feat/attempt-transfer-stats`) → row 26's stall-clock fix.
6. Rows 39/40, 75, 76 and the `small-blob-writes` example, then rows 79 and 82.
7. Rows `empty-hash-client` and `status-many-length` (topic `fix/batch-reads-empty-hash-v0.105.0`, on the row 7 commit), unless upstream answers the empty hash in the store again.

When the real port replays a trial commit whose message already carries `-x` lines naming published commits (every row since 0.103.0), cherry-pick it without `-x`: another trailer would name an unpublished trial commit.

```bash
git fetch --all --tags --prune
git push origin <upstream-tag>          # mirror the upstream tag (e.g. v0.103.1) to the forge
git switch -c upgrade/iroh-blobs-v<upstream version> <upstream-tag>
# cherry-pick -x each row's commits in the order above
# version bump, only if the version rule requires it (Aster's registry has already
# served <upstream version> or higher in the series, as it has 0.103.0..0.103.11):
# set the crate to the next option E version (`1000 * (upstream_patch + 1) + n`), then
git commit -am "chore: release <published version>"
git push origin upgrade/iroh-blobs-v<upstream version>
# do not tag yet: tag after the consumer trial (below)
```

Prefer `cherry-pick -x`; if a patch no longer applies, treat the "What" and "Conflict or porting notes" columns as the specification. Published `upgrade/*` branches and tags are never rewritten; a failed attempt is superseded by new commits and a new version.

An Aster-only fix on the current base is a topic branch based on the upstream release tag (or on the commit of the patch it builds on, as rows 26–35 stack), cherry-picked `-x` onto the current upgrade branch, followed by a version-bump commit to the next option E version (`1000 * (upstream_patch + 1) + n`) (as 0.103.6 through 0.103.10 were cut). A re-pin without a code change (row 5 only) is a commit on the current upgrade branch with no version bump, tagged `aster-iroh-blobs-v<current version>-p<n>` after the consumer trial (as the `-p1` sweep tags were).

Validate in this repository:

```bash
rustfmt --edition 2021 --check <files the new commits touch>   # not cargo fmt --check: see below
cargo test --all-features
cargo clippy --all-features --all-targets -- -D warnings
cargo check --lib          # catches the row 27 class of standalone feature gaps
```

`cargo fmt --check` does not pass on this line: row 23's GC code carries existing fmt drift. Check only the files a commit touches, and do not reformat upstream-only files or carried patch code during a port.

Then re-pin the iroh-docs fork's own `[patch.crates-io]` to the new iroh-blobs commit and run its full suite (`cargo test --all-features`, 118 tests including `tests/sync.rs`): iroh-docs exercises the whole stack, and must be run whenever iroh-blobs moves.

Gotcha when re-pinning this fork's own patch block: `cargo update -p iroh` alone kept crates.io iroh (1.0.2) and reported the patches as unused. Temporarily requiring `iroh = "1.3.0"` and running `cargo update -p <crate>` moved the transitive dependencies; restoring the original spec keeps that lock. In the 1.4.0 wave `cargo update -p iroh@1.1.0 --precise 1.4.0` did it directly. Update only the crates you name, and revert any unrelated lock churn.

Registry provenance: the Aster publisher's `publish-native-stack.py check` clones the fork at the pinned rev and, for a version the registry already serves, downloads the published `.crate` and diffs its `src` tree against the pin (`published_source_drift`); a mismatch fails the check. It therefore detects divergence between the pin and what the registry serves in `src`; `Cargo.toml` dependency metadata is rewritten during packaging by design and is not compared. To inspect other files by hand, extract the published `.crate` and diff it against the source. Registry versions are immutable; never yank or overwrite a published version.

Aster validation after updating pins, from the Aster repository root:

```bash
cargo fmt --check
cargo clippy --manifest-path bindings/python/rust/Cargo.toml -- -D warnings
cargo test -p aster_transport_core
cargo test -p aster --all-features
uv run maturin develop -m bindings/python/rust/Cargo.toml
uv run pytest tests/python/ -v --timeout=30
```

Tag only after the Aster consumer trial passes against these exact commits (tags cannot be moved):

```bash
git tag -a aster-iroh-blobs-v<published version> -m "Aster iroh-blobs v<published version>" <release commit>
git push origin aster-iroh-blobs-v<published version>
# re-pin only: git tag -a aster-iroh-blobs-v<current version>-p<n> -m "..." <re-pin commit>
```

Update `iroh-fork-manifest.toml` in the Aster repository (the only copy), and this ledger's Current release section on `main` (merge upstream `main` first).

Local checkouts: downstream workspaces with `[patch.crates-io]` path overrides into a local checkout (for example portal-sync) build whatever is checked out. After publishing, switch the local checkout to the released tag (for development, the upgrade branch, which can sit past the tag), and run at least one path-override consumer check (for example `cargo check --locked -p portal-cas` in portal-sync).

Before the current branch model, fork `main` mirrored upstream `main` and was reset to it on each port (`git reset --hard upstream/main`, `git push origin main --force-with-lease`). Under the current model `main` is upstream `main` plus one commit (README preamble and this ledger), refreshed with `git merge upstream/main`, and is never reset or force-pushed.

## History

### 0.105.1002-p5 (2026-12-15), current

Re-pin `0e7faf8fc1` to Iroh 1.7.1001-p2 (`e0ee9db02f`), Noq 1.7.1003 (`71a6469cd`) and iroh-util 3fe52ea014 (`-p12`), which carries two BBRv3 fixes (the application-limited marker is renewed after an ACK; the model updates once per complete ACK sample). Only the standalone patch block and lock changed. The suite passed (`cargo test --locked --all-features`: 279 passed, 0 failed, 1 ignored).

### 0.105.1002-p4 (2026-12-14)

Re-pin `cae5466dda` to Iroh 1.7.1001-p1 (`74f41d088a`) and Noq 1.7.1002 (`7f499557a`), and iroh-util 0e701b4f71 (`-p11`), whose Retry integrity tag no longer needs RustCrypto `aes-gcm`. Only the standalone patch block and lock changed. The suite passed (279 passed, 0 failed).

### 0.105.1002-p3 (2026-12-14)

Re-pin `5cb2fa83a3` to Iroh 1.7.1001, Noq 1.7.1001 and iroh-util `-p10`, the iroh 1.7 wave. Only the standalone patch block and lock changed. The suite passed (279 passed, 0 failed).

### 0.105.1002-p2 (2026-12-10)

Re-pin `ad43b7378b` to Iroh 1.6.1002 and Noq 1.6.1002, the post-quantum key-exchange wave. Only the standalone patch block and lock changed.

### 0.105.1002-p1 (2026-12-05)

Re-pin `9d44923c0e` to the Iroh and Noq 1.6 wave. Only the standalone patch block and lock changed.

### 0.105.1002: downloader shutdown (2026-12-03)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.105.0` (`7a7c410f31`) | `aster-iroh-blobs-v0.105.1002` | `8433aefd3268e1cb5333f3ff4ed61fbbc8834e61` | `upgrade/iroh-blobs-v0.105.0` |

- **0.105.1002** (`8433aefd`): `fix/downloader-shutdown` (`0cbb4d9e`, `-x`): a new `Downloader::shutdown()` aborts and joins in-flight downloads before the store closes and refuses later ones (ax-reported: stopping a node hung on an in-flight download). Lib downloader tests 23 passed; the new test fails without the abort; full suite 255 + 3 + 3 green; clippy clean. iroh-docs 0.101.1039 builds on it (`engine-shutdown-ends-downloads` calls `downloader.shutdown()`).

### 0.105.1001-p5: re-pin onto iroh 1.5.1003-p1 (2026-12-03)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.105.0` (`7a7c410f31`) | `aster-iroh-blobs-v0.105.1001-p5` | `0d205eaad395eb0b025e1b1644578a054d5fd6a4` | `upgrade/iroh-blobs-v0.105.0` |

- **p5** (`9670bf00`): re-pin only, to iroh `e3d62a07` (1.5.1003-p1) and noq `c61de27d9` (1.5.1003) — the 2026-12-03 ring-removal wave (defaults on aws-lc-rs). No source change; suite green on the re-pinned stack. Consumer-trial caveat: the tag is suite-qualified, not consumer-trial-qualified (see the iroh fork's 1.5.1003 entry).

### 0.105.1001: upstream v0.105.0 (2026-11-24)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.105.0` (`7a7c410f31`) | `aster-iroh-blobs-v0.105.1001` | `ed663eafa27d2980c0c467c04b6f3d381d7fa5f5` | `upgrade/iroh-blobs-v0.105.0` |

- Full port onto upstream v0.105.0 in the 2026-11-24 fork-pin wave: 34 commits over the tag. Upstream v0.105.0 (20 commits): irpc 1.0 (#335), `Store::from_client` (#259), tag and temp-tag listings now yield `Result` items (#344), provider event mask rules, `unstable-util` gates, push outcome reported to the pusher, the empty hash answered in the client and never in the store (#341), a new fs-store `CrashConsistency` option (`ProcessCrash` default: no file fsyncs, boot-id in a new `meta-0` table, recovery on a changed boot id; `PowerLoss`: fsync data files and directory before recording), import syncs before recording complete, `TryReference` export falls back to copy across drives, and #340, which absorbs row 86.
- Rows: 86 absorbed (#340, dropped). 6, 7, 23, 39, 40 and 76 resolved conflicts (notes in each row); 5, 8, 26, 28, 34, 35, 38, 75, 79 and 82 carried. Two new rows: `empty-hash-client` (upstream #341 broke our batch reads of `Hash::EMPTY`; found by `docs_batch_read` in the trial) and `status-many-length` (the exact-length check found by the independent review).
- Independent review (a sidekick agent over ax, given the code and the intended behaviour, not our conclusions): B1 accepted (the empty-hash handling is correct for both stores, ordering and repeats included); B2 confirmed and fixed (row `status-many-length`), with one defect in the first fix found and corrected; B3 noted (the store keeps its raw EMPTY special case); B4 tests added.
- Branch order: release `3a6d7b7bd`, then a `style:` commit `47572d4f8` over the five conflict-resolved files (`src/api/blobs.rs`, `src/store/fs/meta.rs`, `src/store/fs/meta/migrate.rs`, `src/store/fs/meta/proto.rs`, `src/store/mem.rs`: the port's conflict resolution left long import lists and one call on a single line; the old pin and the upstream tag are fmt-clean in those files), then the no-rpc fix `ed663eafa`, so the pin is the head, not the release commit; moving the release commit last would need a version bump. The upstream tag `v0.105.0` was missing on `origin` and was mirrored in this wave.
- Suites: 278 passed, 0 failed, 1 ignored (lib 254, 3, 3, 18; the trial's 271 plus seven new tests); clippy `-D warnings` (all features, all targets) passes; `cargo check --no-default-features --lib` passes; one copy each of iroh, iroh-base, iroh-relay, iroh-dns, noq, noq-proto and noq-udp, plus one iroh-util; `patch.unused` 0; no crates.io iroh or noq. Mixed-version smoke test: a 3 MiB blob fetched by ticket both ways between 1.4 and 1.5 nodes. Small-blob writes: see row 75.

### iroh 1.4.2003 and noq 1.4.1002 re-pin (2026-11-10)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.104.1` | `aster-iroh-blobs-v0.104.2001-p1` | `86ef7da07d5883d2c8bc25e32b45314571d0025d` | `upgrade/iroh-blobs-v0.104.1` |

- **`aster-iroh-blobs-v0.104.2001-p1`** (`86ef7da0`): re-pin only (row 5; "build: re-pin noq 1.4.1002 and iroh 1.4.2003"), to iroh `370b54434` (Aster iroh 1.4.2003), noq `4e193fb2d` (Aster noq 1.4.1002) and iroh-util `f91c1f97` (`aster-iroh-util-v0.7.1001-p1`), the "vpn-paths" wave. No code or version change; the crate stays 0.104.2001. Validation: `cargo test` main suite 204 passed (1 ignored), 0 failed.

### iroh-family upstream wave (2026-11-09)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.104.1` | `aster-iroh-blobs-v0.104.2001` | `da34ac02aeaba0cb80c71b6f29de7ff643b7e39c` | `upgrade/iroh-blobs-v0.104.1` |

- **0.104.2001** (`da34ac02`): port onto upstream v0.104.1 (`1fbb0272`), 29 commits over the tag in the reapply order above: row 5 (`7b6bf5cf`), rows 6 and 7, row 38, row 86 (new), row 23 fixes 1–3 re-cut and fix 4's tests (from `fix/gc-sweep-custody-v0.104.1`), the downloader line (rows 8, 26, 28's zstd half, 34 with the iroh-util 0.7.1001 requirement `6b4fcfdd`, 35, 26's stall clock), rows 39/40, the `small-blob-writes` example (`9b0a9930`, `7527175c`, `e0593ea7`), 75 (group commit and batch default), 76, 79, 82, and the version (`da34ac02`). Row 27, row 28's builder half, row 75's `max_write_duration` part and row 23's fix 4 code are dropped as upstream (see "Upstreamed or dropped"). Option E: upstream patch 1, n = 1. iroh-docs re-pins to it in `aster-iroh-docs-v0.101.1034`; Aster passes the GC protect callback to `gc_run_once` instead of calling it first.
- Validation at the pinned commit: `cargo test --locked --all-features` lib 204 (1 ignored), `tests/blobs.rs` 3, `tests/tags.rs` 3, doc 17, all passed; clippy `--all-features --all-targets -D warnings` clean. One iroh in the graph (the dev-dependency `iroh-mdns-address-lookup` 0.6 resolves the forked iroh).

### 0.103.2004 (2026-11-08)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.2004` | `3208a99e53e75baf5b539e924e50b5e914fa0f9d` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.2004`** (`3208a99e`): row 82 (redb 4.5.0). Lib and integration suites pass; iroh-docs re-pins to it as `aster-iroh-docs-v0.101.1033`.

### 0.103.2003 (2026-11-08)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.2003` | `275c207e4cf1b89344250c4456ffad86d1122254` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.2003`** (`275c207e`): row 79 (zstd 0.14.3 floor); the lockfile also moves zstd, rustls-webpki, webpki-roots, webpki-root-certs and ctutils past their advisories (`16020008`). 153 lib tests pass; iroh-docs re-pins to it as `aster-iroh-docs-v0.101.1032`.

### 0.103.2002 (2026-11-07)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.2002` | `e7937c995dd0b947234e5759a2a81d5609fa900e` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.2002`** (`e7937c99`): rows 75 (group commit, write batch cap and duration) and 76 (merged `blobs-1` row with a migration at open). `cargo test --all-features` 153 lib tests plus the integration suites pass; iroh-docs re-pins to it as `aster-iroh-docs-v0.101.1031-p2`.

### 0.103.2001 (2026-11-07)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.2001` | `d5116409d990f1b1a79be7c58c4d71d4d557fc96` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.2001`** (`d5116409`): the code of 0.103.14, renumbered into the fork patch space (option E: upstream 0.103.1, our patch 1). 0.103.14 was never published: the Aster publish refused it as outside that space. Cargo.toml and Cargo.lock only; `cargo check` clean.

### 0.103.14 (2026-11-07), never published

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.14` | `750b04f36bccb27252c502f0a7de580114ef7ef9` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.14`** (`750b04f3`): rows 39 and 40, plus `a3271cd3` (`cargo fmt` of three files the branch had left unformatted). `aster-iroh-blobs-v0.103.13` (`cba9ace7`) tagged rows 39 and 40 before the stream-transform sync fix (`55cd02e3`) and was never pinned or published; tags are immutable, so the fix is 0.103.14. Validation: `cargo test --all-features`, 143 lib passed (2 ignored) plus integration suites; the get-many tests 30 of 30 in a loop; clippy `--all-features --all-targets -D warnings` clean.

### iroh 1.4.2002 and noq 1.4.1001 re-pin (2026-10-28)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.12-p4` | `825b70e865d81e12891c77ae370bdd8de11aa393` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.12-p4`** (`825b70e8`): re-pin only, to iroh `9ba1447d` (Aster iroh 1.4.2002), noq `379f73677c` (Aster noq 1.4.1001) and iroh-util `b28211ec` (0.6.3-p7). Only Cargo.toml's `[patch.crates-io]` and Cargo.lock change (iroh, iroh-base, iroh-dns, iroh-relay to 1.4.2002; noq, noq-proto, noq-udp to 1.4.1001); the crate is not republished. Validation: `cargo test --locked --all-features`, 161 passed, 0 failed (3 ignored); clippy `--all-features --all-targets -D warnings` clean. The earlier commit `9b5c9831` (iroh `34ad5b11`, noq 1.4.3) was superseded by `825b70e8` before tagging, because noq's version moved from 1.4.3 to 1.4.1001 under the fork version rule (option E); nothing at it was tagged or published.

### iroh 1.4.2001 re-pin (2026-10-25)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.12-p3` | `cb866dae6d75285cfd599264e660af4a26db4de8` | `upgrade/iroh-blobs-v0.103.1` |
| `v0.103.1` | `aster-iroh-blobs-v0.103.12-p2` (pinned the superseded iroh 1.4.1, never published) | `7a860e0a17de413fa34cc41dc025987b3dd5492c` | `upgrade/iroh-blobs-v0.103.1` |

- **`aster-iroh-blobs-v0.103.12-p3`** (`cb866dae`): re-pin only, to iroh `0739c259` (`aster-iroh-v1.4.2001`), the same iroh source as `aster-iroh-blobs-v0.103.12-p2` published under the fork version rule; the iroh 1.4.1 commit `aster-iroh-blobs-v0.103.12-p2` pinned was tagged but never published. Suite re-run at the new commit, all passed.
- **`aster-iroh-blobs-v0.103.12-p2`** (`7a860e0a`): re-pin only, to iroh `68b684ea` (`aster-iroh-v1.4.1`: the port onto upstream 1.4.1 and row 44, the net report no longer waiting 3 s on an IPv6 path that drops UDP), and its re-pinned siblings. Only Cargo.toml's `[patch.crates-io]` and Cargo.lock change; the crate is not republished. Validation: `cargo test --locked --all-features`, lib 138 passed (3 ignored), integration 3 + 3 + 17 passed.

### noq 1.4.2 re-pin (2026-10-22)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.12-p1` | `63ec9fc4afc9f098c932ebc6443266509e64f420` | `upgrade/iroh-blobs-v0.103.1` |

- **0.103.12-p1** (`63ec9fc4`): re-pin only (row 5), to iroh `91a92aa0` (1.4.0-p2), noq `a3c70b7a` (1.4.2, incremental BBRv3 packet history) and iroh-util `c9b91fce` (0.6.3-p4); the lock follows with no other moves. No source change; the crate stays 0.103.12 and publishes from the 0.103.12 code. Validation (`--locked --all-features`): lib 138 passed (3 ignored), blobs 3, tags 3, doc 17; clippy `--all-features --all-targets -D warnings` clean.

### 1.4.0 wave (2026-10-21)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.1` | `aster-iroh-blobs-v0.103.12` | `5e1f4a6fe47c8c8728c9344e841ea841a0c4982c` | `upgrade/iroh-blobs-v0.103.1` |

- **0.103.12** (`5e1f4a6f`, tag `aster-iroh-blobs-v0.103.12`, 2026-10-22): row 26's stall clock stops while an attempt waits on local work (`97d86c31`, cherry-picked `-x` from `fix/stall-guard-local-work` `eae1aada`), on top of `6f6b4195`, the re-pin of row 5 to iroh `41ec78b1` / noq `13dcb5b7` (1.4.1) / iroh-util `8c7947b6`, which was never tagged on its own. The registry already served 0.103.11, so the version is 0.103.12.
- Validation (macOS, 2026-10-22, `--locked --all-features`): lib 138 passed (3 ignored) + 3 + 3 + doc 17; clippy `--all-features --all-targets -D warnings` and `--all-targets` clean; `downloader.rs` and `remote.rs` rustfmt clean, the same 6 pre-existing diffs elsewhere. Load proof: 50 consecutive full lib runs (two concurrent suite streams plus six busy-loop CPU burners) with the formerly flaky test passing every time; the `6f6b4195` binary failed it 5 of 18 single-stream runs and 2 of 16 runs under the same harness. The topic branch passes clippy and the 35 downloader/zstd tests on its own base. iroh-docs re-pinned to `5e1f4a6f`: 132 passed, 4 ignored.

- **0.103.11** (`1ec44e44`, tag `aster-iroh-blobs-v0.103.11`): a full port onto upstream `v0.103.1` (upstream delta from `v0.103.0`: #270, per-request-type modes in `EventMask`; logging of errors the provider and fs store had dropped; the release commit). `upgrade/iroh-blobs-v0.103.1` was cut from `v0.103.1` and every code row was cherry-picked with `-x` from `upgrade/iroh-blobs-v0.103` in the reapply order above (rows 5 and 34's requirement bump are new commits): row 5 `f4fb924b`, rows 6–7 `6174d23d` `c7c3e6c8`, row 38 `e698ced3`, row 23 `d3a95af3`..`268f23c5`, row 27 `4277ccab`, row 8 `031b0902`..`05683aec`, row 26 `032d6d98`, row 28 `f82dce8b` `36dda67d`, row 34 `15d47bdb` `e5797e59`, row 35 `7e10ccba`, release `1ec44e44`. Upstream absorbed no row; #283 (row 28) is still unreleased. The registry already served 0.103.1…0.103.10, so the version is 0.103.11.
- Stack: iroh `261ad623` (1.4.0), noq `535bd884` (1.4.0), iroh-util `a90ea88d` (0.6.3-p2). The lock had a second, crates.io iroh 1.1.0; `cargo update -p iroh@1.1.0 --precise 1.4.0` left one iroh and one noq in the graph.
- Validation (macOS, 2026-10-21): clippy clean; 136 passed (3 ignored) + 3 + 3 + 17. `cargo fmt --check` reports the same 6 pre-existing diffs in patch code as the 0.103.10 pin `bcd00bb2`.
- Flaky: `downloader_idle_timeout_fails_over_from_a_stalled_provider` (row 26) fails intermittently here and on the 0.103.10 pin alike (it passed in this run). Root cause fixed in 0.103.12.
- Row 38 (`gc_run_once`) backfilled: carried since rc.1, never in this ledger.

### 1.3.0 wave (2026-10-03 onward)

The iroh 1.3.0 wave had no upstream iroh-blobs release that forced a re-port; base stays `v0.103.0`. Releases in this wave, newest first:

| Version | Commit | Tag | Change |
|---|---|---|---|
| 0.103.10 | `bcd00bb2` | `aster-iroh-blobs-v0.103.10` | Row 35 (per-attempt transfer stats). Pin until 0.103.11 (2026-10-21). |
| 0.103.9 | `094bdd2f` | `aster-iroh-blobs-v0.103.9` | Row 34 (retire a silent or lost connection and retry once), plus the re-pin to iroh/noq 1.3.2 and iroh-util 0.6.3. |
| 0.103.8 | `4971183c` | `aster-iroh-blobs-v0.103.8` | Row 28 (zstd stream transport, with the port of upstream #283), 2026-10-15. Committed and tagged locally first; the Aster repository kept 0.103.7 until the branch, tag and registry crate were published. |
| 0.103.7 | `f04ca2cd` | `aster-iroh-blobs-v0.103.7` | Row 27 (fs-store tokio features), 2026-10-14. |
| 0.103.6 | `8fa6fea6` | `aster-iroh-blobs-v0.103.6` | Row 26 (provider stall fail-over), 2026-10-14. Never reached the registry: its package verification failed in the Aster 0.3.1014 promote job (row 27 fixes that). |
| 0.103.5-p1 | `712ce693` | `aster-iroh-blobs-v0.103.5-p1` | Intermediate re-pin on noq 1.3.0, superseded the same day. Do not pin it. |

- Same-day follow-up after noq 1.3.1: the fork's own patch block was re-pinned to iroh `1974e958` and noq `867a3a9a`. Lock and pin changes only; the crate version was unchanged and the publisher skipped it as identical. Validation: iroh-blobs 133 tests, clippy clean; `cargo fmt --check` reported existing drift in the GC patch code (row 23), which these commits do not touch.
- At that point the iroh-docs fork's own patch block still named iroh-blobs `b535aa30`; harmless (the Aster repository's root patch overrides it and the registry dependency is `0.103`). iroh-docs 0.101.5-p2 (2026-10-16) re-pinned it to `bcd00bb2`.

### 1.0.1 wave (2026-07-02)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.0` | `aster-iroh-blobs-v0.103.5-p2` | `b535aa30ae61f82a1b048015817bf4365862ce62` | `upgrade/iroh-blobs-v0.103` |

- No upstream release; pins unchanged from the 1.0 wave until the additions below.
- **2026-08-13, 0.103.1** (tag `aster-iroh-blobs-v0.103.1`): three post-tag commits (row 8): downloader progress observability, its monotonicity follow-up, and a test/contract tightening. Canonical source branch `feat/multifetch`, based on `v0.103.0`. The registry's immutable `iroh-blobs 0.103.0` had been published mid-development and is byte-identical to `1f01a087` (verified by diffing the extracted `.crate` against each rev), so consumers already had the multifetch progress work. The bump to 0.103.1 is hygiene (the delta from that archive is a doc comment plus a test assertion, no behavioural code) and restores one version = one source state. Do not yank 0.103.0.
- **2026-08-13 sweep (`-p1` tags):** the fork's own `[patch.crates-io]`, which had named the GitHub mirror at the 1.0.0-wave iroh (`3c329f0c`) and noq (`ddb8829d`), was moved to Forgejo at this wave's revisions, in dependency order noq → iroh → iroh-blobs → iroh-docs / iroh-gossip. No `src` change, no version change, nothing republished.
- **2026-08-24..26, 0.103.2–0.103.5 (row 23), remediated 2026-08-27:** during the portal-sync cutover campaign the GC sweep-custody stack was committed directly on `upgrade/iroh-blobs-v0.103`, with no topic branch and no `-x` trailers. `fix/gc-sweep-custody` (`64b1631c3e`, all four fixes stacked on `v0.103.0`) was reconstructed afterwards; it compiled and passed its regression tests before push. Its trailers point at the upgrade-branch release commits, the opposite of the normal flow, because the releases existed first. Released tags and registry artifacts were not touched. The upgrade branch then sat past the 0.103.5 tag with post-release GC docs commits.
- Validation: per-fork fmt/clippy (`-D warnings`, `--all-features --tests`)/tests, then downstream `aster_transport_core` (242) and `aster --all-features` (94), PyO3 clippy clean, `maturin develop` and 1117 Python tests.
- Local checkout at the end of the cycle: `aster-iroh-blobs-v0.103.5` (released code); the upgrade branch for development.

### 1.0 wave (2026-06-21)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.103.0` | `aster-iroh-blobs-v0.103.0` | `60d098c99d6a759b5b1bf0df635b149b50c74775` | `upgrade/iroh-blobs-v0.103` |

- Patch stack carried forward unchanged from rc.1; everything cherry-picked clean except a `Cargo.lock` regeneration. Tag == pinned commit == validated code.
- Validation: per-fork fmt/clippy/tests, then `aster_transport_core` (229) and `aster` (68) Rust tests and `maturin develop` + 1117 Python tests.

### rc.1 port (2026-06-07)

- Before the port Aster pinned `e20ff0292d` (`fix/iroh-blobs-batch-status`); upstream base `v0.102.0` (`099e7cfd`), target the same; stack range `v0.102.0..fix/iroh-blobs-batch-status`. Earlier upgrade branch name: `upgrade/iroh-blobs-v0.101`.
- Ported and published through `e20ff029`: fork `main` mirrored upstream `main` (`099e7cfd`); branch `upgrade/iroh-blobs-v0.102` pushed to `aster-rpc/iroh-blobs`; tag `aster-iroh-blobs-v0.102.0` marks the base rc1 port. The batch read and batch status fixes were also published on `fix/iroh-blobs-batch-small-reads` and `fix/iroh-blobs-batch-status` so later ports can cherry-pick them directly.

| Commit | Purpose |
|---:|---|
| `94964e8e` | Cherry-pick of `14a2286e`: Aster iroh/noq `[patch.crates-io]` entries, updated to explicit rc1 revs. |
| `39ad2947` | Ignore local `docs/aster/` internal notes. |
| `c23a66ac` | `Cargo.lock` resolves the Aster iroh/noq fork crates. |
| `a0cbdd15` | `Blobs::get_bytes_many_if_complete` (row 6). |
| `e20ff029` | `Blobs::status_many` (row 7). |

- Validation: `cargo fmt --check`; `cargo test -p iroh-blobs test_get_bytes_many_if_complete -- --nocapture`; `cargo test -p iroh-blobs test_status_many -- --nocapture`; `cargo test --all-features`; `cargo clippy --all-features --tests -- -D warnings`. Downstream, through the Aster repository and portal-cas: `cargo test -p aster_transport_core`, `cargo test -p aster namespace`, `cargo test -p portal-cas`, `cargo test -p portal-sync-session`, `cargo clippy -p aster_transport_core -p aster -- -D warnings`, `cargo clippy -p portal-cas -p portal-sync-session -- -D warnings`.
- Perf triage (2026-06-07) tested whether H2's remaining small-file wall clock came from per-blob fs-store fsync in iroh-blobs. A no-network `import_bao_bytes` probe disproved it for H2: 500 × 128-byte blobs imported in ~31 ms serial / ~11 ms concurrent, while 500 × 20 KB above-inline blobs took ~3.1 s serial / ~1.8 s concurrent. The H2 files (`fN\n`) are below the inline threshold, so no fs-store patch was added. The measured fix was downstream (Aster commit `e741e31`), reusing a node-level blob `Downloader` instead of constructing a downloader actor and connection pool per hash.
- The rc.1 command sequence was `git cherry-pick -x 14a2286e` onto `upgrade/iroh-blobs-v0.102` from `v0.102.0` (after reviewing `v0.101.0..v0.102.0`), then tag `aster-iroh-blobs-v0.102.0`. The Aster root patch block then pointed at `https://github.com/aster-rpc/iroh-blobs`; it now points at the Forgejo repository.
- Until replacement tags were cut, path-override consumers kept the local checkout on the `fix/iroh-blobs-batch-status` tip; the end-of-cycle checkout tag was `aster-iroh-blobs-v0.102.0`.
