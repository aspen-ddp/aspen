# Global object and transaction size caps

## Intent

Aspen's size limits are fuzzy today. A pool's `maxSliceSize` is optional (without one, the client only stops an
object at the IDA's ~2 GiB length limit), and what a store will actually accept is half its device's CRL stream, a
per-device value fixed when the CRL is created (64 MiB floor by default, but `crl-max-file-size-mb` accepts 1 MiB).
A transaction past a store's CRL limit is dropped by `StoreAdmission` with no reply (`PrepareAdmission.Oversized`), and
the client sees `TransactionOutcomeUnknown`: a silent failure that no client can predict.

Replace this with two fixed, system-wide caps that every client checks before sending, and that every store is
guaranteed to accept.

## Goals

- **Object cap: 8 MiB** (`8 << 20` bytes) of logical object size, for data and key-value objects, including growth by
  append and ranged write.
- **Per-store transaction cap: 32 MiB** (`32 << 20` bytes) per store per transaction, counted exactly as
  `CrlAdmission` counts it (`TxOverheadBytes` + serialized transaction description + each object update's bytes for
  that store).
- An over-cap transaction fails at build time with a clear, typed exception; it is never sent.
- Every store of a correctly configured system accepts every transaction the client lets through.

## Non-goals

- Changing the CRL's design or its "one transaction fits in half a stream" rule. The 64 MiB minimum will be
  revisited separately; this change only makes the CRL's floor follow from the cap.
- Chunking support for applications. AmoebaFS, amoeba-disk and lucene-aspen-opensearch adapt themselves.
- Compatibility with persisted data (not required).

## Anti-goals

- A store that silently drops a legal transaction. That is the failure being removed.
- Per-device or per-store published limits that clients must look up (the fuzziness being removed).

## Approaches

1. **Fixed constants, exact client check, CRL floor derived from the cap (chosen).** Caps live in `common`; the
   client counts each store's bytes exactly as the store will; the CRL refuses sizings too small for the cap; the
   store's `Oversized` drop stays as a backstop that should never fire.
2. Conservative pre-encoding client check (raw object bytes + description <= cap). Simpler, but counts every object
   against every store, so it rejects valid multi-pool transactions and disagrees with what stores count. Rejected.
3. Stores publish their CRL limit in metadata; clients read it. Reintroduces per-device fuzziness. Rejected.

Dependency direction (decided): the caps are primary and the CRL fits them, not the reverse, so revisiting the CRL
minimum later leaves the caps unchanged.

## Design

### Constants and counting (`common`)

- One home in `common` for `MaxObjectBytes = 8 MiB` and `MaxStoreTransactionBytes = 32 MiB`, public (applications
  are ordinary users and need them).
- The per-store byte count moves to `common` so the client and `CrlAdmission` share one function; `CrlAdmission`'s
  constants (`TxOverheadBytes`, `ObjectUpdateOverheadBytes`) move or are re-exported from there. One formula, no
  duplicate.

### Client (`TransactionBuilder.buildTransaction`)

- `checkObjectSize`: the limit is the minimum of the pool's derived `maxObjectSize`, the IDA's length limit, and
  `MaxObjectBytes`. This covers overwrites, appends, ranged writes and allocations with initial content.
- After the per-store `TransactionData` map is built, compute each store's count with the shared function and throw
  a new public `TransactionSizeLimitExceeded(store, bytes, limit)` if any store exceeds `MaxStoreTransactionBytes`.

### Pools and allocation groups

- A pool's and a group's effective object limit is capped by `MaxObjectBytes`: `maxObjectSize` never exceeds it, and
  the effective slice limit (`effectiveMaxSliceSize`, the group's `maxSliceSize`) is lowered to the slice an
  8 MiB object encodes to under the pool's IDA when no tighter limit is set. Stores already enforce the slice limit
  (including `maxKVSliceSize` for key-value growth the client cannot check), so they enforce the object cap with
  no new server path. A declared `maxSliceSize` may only be tighter.

### CRL

- `CrlSizingDefaults.MinStreamBytes` becomes `2 * (MaxStoreTransactionBytes + EntryOverheadReserve)` (+ the
  `TxOverheadBytes` margin if needed), rounded up to `StreamAlignment`: about 64 MiB + 16 KiB. Then
  `maxTransactionBytes >= MaxStoreTransactionBytes` for every accepted sizing.
- `resolve` refuses an explicit `crl-max-file-size-mb` below the floor (`CrlConfigInvalid`, as today for invalid
  sizings).
- An existing CRL whose recorded stream size is below the floor is refused at open (decided; includes every device
  made with today's exact 64 MiB default). It needs recreating.
- `SimpleCRL`'s own `maxTransactionBytes` and the store's `Oversized` drop stay as backstops.

### Tests (decided)

- Production config paths always enforce the floor. Server test fixtures (`ControlFixture`, `DeviceCrlSuite` and
  similar) may lower it through a test-only setting so they keep 1 MiB CRLs and stay fast. The setting is not part of
  the public device config and not used by `TestNetwork`. `SimpleCRL` unit tests, which construct it directly, are
  unaffected.
- New tests: object cap on overwrite/append/ranged write/allocation; per-store cap (one store over, transaction
  spread across stores under); KV growth past the cap rejected by stores; CRL config below floor refused; existing
  undersized CRL refused at open.

### Documentation

- Root `CLAUDE.md`: the AllocationGroups/`maxSliceSize` line changes (an invariant changes, so the root file is
  updated). Module guides: `client/CLAUDE.md`, `client/internal/transaction/CLAUDE.md`, `common/metadata/CLAUDE.md`,
  `server/crl/CLAUDE.md`, `server/store/CLAUDE.md` (Oversized is now a backstop).
- After the change: `sbt publishLocal`, then `sbt test` in AmoebaFS and amoeba-disk.

## Left to the builder

- Exact names and the package of the constants and the shared counting function.
- How to compute "the slice an 8 MiB object encodes to" per IDA (e.g. `calculateEncodedSegmentLength`) so that
  `ida.maxObjectSize(slice) >= MaxObjectBytes` and the object limit is then clamped to exactly 8 MiB.
- Mechanism of the test-only CRL floor override.
