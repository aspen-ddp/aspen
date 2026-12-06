# KeyValue slice format change: proposal

Date: 2026-12-05. Follows Part 4 of `2026-12-05-kv-read-path-performance-design.md` (the "read path design" below).
Status: closed. The two format-free steps landed on main (`e192df85`, `3db3436a`); the format change (C) was dropped
after Step 2 (see "Step 2 result").

## Verdict

None of the candidate format changes is justified by the current numbers. Each cost they target has a format-free
fix:

1. **Seeking a key without scanning the node.** This was the case for an offset-indexed encoding. The store already
   keeps every cached KeyValue object decoded in memory (`ObjectState.kvState`), so a `readKeys` can be answered by
   map lookups instead of a scan of the encoded bytes. A prototype measured -7% (rep) and -10% (rs) on a single-caller
   `get`, and +4.5..+10.7% concurrent throughput. A format change cannot beat a map lookup for a cached object.
2. **Full-node reads on Reed-Solomon pools.** These are 3x the Replication cost (`read-full` rs ~510 us against rep
   ~155 us). The cost is three replies each decoded into its own map and merged, because RS replies are never byte
   identical. A **split layout** (candidate C below) would make the replies identical outside the value bytes. A
   client-side **positional merge** (C') gets the same effect with no format change, because stores holding the same
   keys already store them in the same order.

Recommended order:

- (a) Land the in-memory `readKeys` lookup on main (measured; meets the keep rule).
- (b) Build and measure the positional merge on main.
- (c) Go to the branch for the split layout only if (b) leaves RS `read-full` more than 1.5x Replication's.

The branch plan for (c) is below, so it is ready if (b) falls short.

## What the numbers say the remaining cost is

All rows: KVGetBenchmark, `taskset -c 0-3`, one session. Before = main at `eb55cccf`; after = the in-memory lookup
prototype (below). Medians of 7 trials, spread (max-min) in parentheses.

| Row | `eb55cccf` | prototype | change |
|---|---|---|---|
| rep get-full | 94.86 us (7.94) | 88.22 us (2.46) | -7% |
| rep get-readKeys | 88.55 us (4.04) | 84.17 us (2.83) | -5% |
| rep read-full | 154.45 us (79.48) | 159.39 us (58.90) | path unchanged, noise |
| rs get-full | 106.02 us (1.41) | 95.60 us (3.50) | -10% |
| rs get-readKeys | 99.87 us (8.57) | 91.87 us (5.69) | -8% |
| rs read-full | 521.79 us (143.29) | 500.35 us (133.96) | path unchanged, noise |
| rep conc gets/s, 4 / 8 callers | 12948 (256) / 14248 (395) | 13526 (142) / 15154 (225) | +4.5% / +6.4% |
| rs conc gets/s, 4 / 8 callers | 11807 (484) / 12572 (444) | 12755 (547) / 13914 (339) | +8.0% / +10.7% |

What these numbers say:

- **A `get`** is now 88-106 us pinned. In the last profile, store threads were 40% of its samples and the
  `PartialRead.filter` scan was ~80% of those. Taking the scan out entirely (the prototype) is worth 5-10% end to end.
  That is the most any seek-oriented format could save on a cached object, because the lookup is already O(keys
  requested).
  - Most of what remains is client-side and in the hand-offs: read driver setup, reply delivery, TierEngine descent.
    No slice format touches those.
- **A full-node read** costs ~155 us on Replication and ~510 us on RS(5,3,4). The spreads are wide (59-143 us), but
  the 3x gap is far outside them.
  - The stage table in the read path design shows why: RS small restore-total is 348 us against 39 us for Replication
    (After Task 6). The cause is three replies decoded and merged, not the Reed-Solomon arithmetic ("How big a factor
    is erasure decoding": 15-20 us per node with data slices, 135-150 us when a parity slice is restored).
  - Replication escapes this because its replies are byte identical, so they decode once (Task 5's shared decode).
- **Who pays for full-node reads.** Every TKVL write reads its tier-0 node in full (`TierEngine.containingNode` with
  `write = true`), as do range walks (`foreachNode`, `ListBatch`), the root, upper tiers on a cache miss, and joins.
  On RS/RARS pools this is the largest remaining read cost. On Replication pools it is not.
- **Not measured: reads of objects the store has not cached.** A cache miss builds an `ObjectState`, which decodes
  the whole node into `kvState` (`ObjectState` constructor) before any read is answered. The Task 8 profile put that
  decode at ~62% of a get's samples when it ran per read. A workload whose working set exceeds the store's object
  cache budget (`HostObjectCache`) pays it on every miss, on top of the backend read. The benchmark never misses.

## The in-memory lookup (format-free, measured)

Landed on main after this proposal; the code is the prototype described here, with tests.

The prototype is a 66-line diff and is not committed; the two bullets below describe all of it.

- `PartialRead.filter(os: ObjectState, readType)` handles a KeySet read of a KeyValue object with a `kvState`. It
  copies the header bytes from `os.data` (a walk of the 1-5 header fields, not of the entries), then encodes each
  requested key that is present, from `kvs.content.get(key)`, in the order of the request's distinct keys. Every other
  read falls through to the existing byte filter.
- `Frontend.readForNetwork` and the parked-read path call it with the `ObjectState`.

Why the result is still correct:

- `os.data` is always `kvs.encode()` of the same state. Every change to `kvState` re-encodes it: RequirementsApplyer,
  repair install, and the repair rollback.
- Each entry encodes to the bytes it has in `os.data`.
- Every store receives the same request, so stores with the same entries return byte-identical replies, and Task 5's
  shared decode still applies.

The reply's entry order changes from stored order to request order. That is harmless: it is one key for TKVL `get`,
and the decoder builds a map.

The prototype passed `PartialReadSuite`, `TKVLPartialGetSuite` and `KeyLocksSuite` (40 tests).

To land it on main it needs:

- tests:
  - a `PartialReadSuite` case comparing it with the byte filter on random nodes and key sets;
  - a case where the request repeats a key and names absent keys;
- the full suite;
- the `server/store/CLAUDE.md` line on partial reads.

KeyRange reads keep the byte scan. The decoded map is unordered and the ordering comes with each read; TKVL does not
issue range reads today.

## Candidates

### A. Sorted, offset-indexed encoding

The slice holds an offset table after the header, with entries sorted by raw key bytes, so a reader can binary-search
a key in the encoded bytes.

- **Gain for cached objects:** none beyond the in-memory lookup above.
- **Gain on a cache miss:** it could answer a `readKeys` straight from the backend bytes without building `kvState`.
  But that needs `ObjectState` to decode lazily, which is a separate change. The existing one-pass scan would also
  serve uncached reads under a lazy `kvState`, at ~one pass per read instead of a map build.
- **Range reads:** no help. Sorting by raw bytes is not the tree's ordering, which the store does not know.
- **Cost:**
  - 4 bytes or more per entry, which changes every size computation: `entrySize`, `encodedSize`, `encodedSizeIDA`,
    `idaEncodedPairSize`, `growth`, and TKVL's node-size and split arithmetic;
  - every write must keep the entries sorted, so `kvs.encode()` sorts on each apply.
- **Not recommended.** If uncached reads turn out to matter, measure a lazy `kvState` first, without a format change.

### B. Erasure-code the node's values as one block

One IDA encode of all values per node instead of one per value. Rejected:

- Stores apply key-level updates independently. An Insert carries its own value's segment per store, last writer wins
  per key (`KVObjectState.insertWins`), and blind writes and repairs touch single keys.
- With one block, changing any value changes every store's share of every value. A write of one key would need the
  whole node's values and would collide with every concurrent write to the node, which runs against "collisions are
  expensive".
- The measured Reed-Solomon arithmetic it would save is 15-150 us per full node, well under the merge cost.

### C. Split layout: replicated index section, then per-store value section

Same fields, reordered:

```
mask, min, max, left, right        (as today)
entry count
index section:  n x [16-byte revision][8-byte timestamp][varint key length][key][varint value length]
value section:  n x [value bytes]  (this store's segment of each value, in index order)
```

How it works:

- Each value's offset is the running sum of the value lengths in the index, so no offset table is stored.
- The byte count is the same as today's for every node, so every size computation and the slice limit are unchanged.
- Under every IDA the value length is the same in every store's slice (`calculateEncodedSegmentLength`), so stores
  holding the same entries in the same order have byte-identical index sections.

What it buys:

- **Client:** decodes the shared index once, extending Task 5's shared decode from whole replies to index sections.
  From each further reply it takes only the value segments, by offset, then restores each value from its segments.
- **Expected RS small restore-total:** about Replication's (39 us) plus the value restore (15-20 us with data slices,
  135-150 us with a parity slice) plus slicing (a few us). So roughly 60-200 us against 348 us today. This is an
  estimate from stage numbers, not a prototype measurement; Phase 0 below measures it.
- **Store:** the partial-read byte filter could skip the value section while matching keys, but the in-memory lookup
  already covers cached reads.

What it touches:

- `KVObjectState.encode`, `decode` and `encodeIDA` (including `Bootstrap`'s use of it);
- the client decoder `StoreKeyValueObjectContent` and `KeyValueObjectReader.createObjectState`, plus the shared-index
  merge;
- `PartialRead.reduce` (copy index entries and value segments separately);
- `client/ObjectState`'s conversion through `KVObjectState`;
- the frozen decoder in `KeyValueRestoreOracle` (test only; it keeps the old format for the oracle, so it gains an
  encoder in the new format);
- golden digests and byte-level tests in `KVObjectStateSuite`, `PartialReadSuite` and `StoreSuite`.

What it does not touch:

- size arithmetic, the CRL (it records transactions' update data, not slices), rebuild and repair (they copy slices as opaque bytes
  or go through `KVObjectState`), backends (opaque bytes), the wire codec (the slice travels as a `DataBuffer`);
- amoebafs and amoeba-disk, which see none of these types.

Persisted data is not migrated: backward compatibility is not required, so existing stores are rebuilt or recreated.

Risks:

1. **A mismatch between encoder and decoder silently corrupts reads.** Mitigations:
   - the restore oracle and the equivalence suite, extended to the new encoder;
   - a round-trip property test over random nodes, every IDA and partial reads;
   - a decoder that rejects a value section whose length disagrees with the index sum (`ObjectEncodingError`).
2. **Every existing store becomes unreadable.** Accepted (no compatibility requirement). Development clusters and the
   amoebafs/amoeba-disk test fixtures are recreated, which their test suites already do.
3. **Index sections differ across stores.** Lagging stores, unrepaired keys, or hash-collision order would make them
   differ. Then the shared path does not apply, and the client must fall back to today's per-reply decode and merge,
   which stays as the general path. The equivalence suite must cover replies whose index sections differ.

### C'. Positional merge, no format change

Stores holding the same key set already store their entries in the same order. The stored order is the iteration
order of an immutable `HashMap`, which is canonical for a key set; only keys with equal 32-bit hashes keep insertion
order. Task 5's byte-identical Replication replies depend on this already.

The client can therefore:

- decode the first reply;
- for each further reply, walk its entries in step with the first one's, comparing revision, timestamp, key and value
  length byte for byte, and keep only the value segment;
- on the first difference, fall back to today's decode and merge.

This gives C's gain without a format change. The cost is one extra byte walk per extra reply, which is about the
`PartialRead` scan, not a map build.

It touches only the client:

- `KeyValueObjectStoreState`, so that a reply that matches the shared one keeps its segments rather than a map;
- `KeyValueObjectReader.restoreObject`, which gets a positional path beside `sharedContents`.

It is covered by the existing oracle and equivalence suite, plus cases with differing replies.

## Recommendation

1. **On main:** the in-memory `readKeys` lookup, as a cheap win. It is measured above and meets the keep rule: -7..-10%
   end to end pinned, +6..+11% throughput at 8 callers, beyond the spreads.
2. **On main:** the positional merge (C'). Measure it with KVReadBenchmark's RS/RARS small restore-total and
   KVGetBenchmark rs/rars `read-full`. Keep it under the usual rule.
3. **Branch only if needed:** after step 2, if pinned RS `read-full` is still more than 1.5x Replication's in the same
   session, write the implementation plan for C and build it on a branch (plan below). Otherwise drop C and record the
   numbers.
4. **Separately, if uncached reads matter:** a benchmark with an object cache smaller than the working set, then a
   lazy `kvState` measured against it. Candidate A is reconsidered only if that falls short.

## Branch plan for C (only if step 3 triggers it)

The branch is `kv-split-layout`, from main after step 2. Each phase ends with a commit and the named checks.

- **Phase 0: prototype gate (no production code).**
  - Build a test-only encoder and decoder for the split layout, a shared-index merge, and a KVReadBenchmark stage
    comparing them against main's decoder on RS/RARS small and large nodes.
  - Stop if RS small restore-total does not improve at least 30% beyond spread over C'.
- **Phase 1: format.**
  - Change `KVObjectState.encode`, `decode` and `encodeIDA`, the client decoder, and `PartialRead.reduce`.
  - Add the round-trip property test (random nodes, every IDA, KeySet and KeyRange reductions) and the decoder's
    length check.
  - Run `KVObjectStateSuite`, `PartialReadSuite` and `StoreSuite`, and regenerate the golden digests with a note on
    why.
- **Phase 2: shared-index merge.**
  - `createObjectState` shares the index decode across replies whose index bytes are identical.
  - `restoreObject` restores values by position.
  - Extend the oracle with the new encoder, and the equivalence suite with replies whose index sections differ.
- **Phase 3: confirmation.**
  - Run the full `sbt test`, then `publishLocal`, then the amoebafs and amoeba-disk suites.
  - Run KVGetBenchmark rep/rs/rars for single caller and conc, pinned, back-to-back with main.
  - Run the janusgraph `AspenFixedLengthKCVSTest`.
  - Add a Findings section with before and after.
- **Merge:** only on your approval, after Phase 3.

## Step 2 result: positional merge (C')

Built on main as described in C': non-Replication replies that match the first decoded reply outside their values
are aligned with it and restored by position; anything else takes the general merge. Tests: `AlignedRepliesSuite`
(when a reply aligns, what an aligned reply exposes, restores from every threshold subset and arrival order for RS and
RARS) and RandomAccessReedSolomon(5,3,4) added to `KeyValueRestoreEquivalenceSuite`; full `sbt test` 4782 passed.

Same session, back-to-back, pinned (`taskset -c 0-3`): before = `e192df85`, after = the change. Medians of 7 trials,
spread in parentheses.

| Row | before | after | change |
|---|---|---|---|
| RS small restore-total (KVReadBenchmark) | 362.94 us (3.39) | 150.23 us (4.31) | -59% |
| RARS small restore-total | 367.55 us (14.16) | 153.58 us (5.02) | -58% |
| RS large restore-total | 28.73 us (0.49) | 25.00 us (6.38) | -13% |
| RARS large restore-total | 36.77 us (1.23) | 30.11 us (1.78) | -18% |
| Replication small / large restore-total | 42.43 / 8.13 us | 43.24 / 8.35 us | unchanged (path untouched) |
| rs read-full (KVGetBenchmark) | 496.22 us (145.55) | 338.85 us (56.23) | -32% |
| rars read-full | 499.18 us (100.47) | 329.91 us (49.04) | -34% |
| rep read-full | 122.38 us (28.70) | 120.94 us (44.51) | unchanged |
| rs / rars / rep get-full | 98.27 / 96.36 / 88.42 us | 97.87 / 93.60 / 87.18 us | unchanged (one-key replies) |

Kept: the stage it targets improves 58-59% and end-to-end full reads 32-34%, all beyond the spreads.

The step 3 condition, read literally, holds: pinned RS `read-full` is still 2.8x Replication's (339 vs 121 us). But the
split layout (C) would not close that gap. C' already restores RS from one decode plus value segments, which is what
C was for; C could save only the skeleton comparison, a few us. The restore stages now differ from Replication's by
~107 us (150 vs 43 us small restore-total), and that is the per-value IDA restore (18-22 us), segment copies and
building the result map from positions. The remaining ~110 us of the end-to-end gap is outside the client restore
and not yet attributed: an RS read goes to 5 stores against 3, every RS store reads and sends its slice, and the restore waits for the third
of five replies to match. No slice format change touches those. Recommendation: drop C. The next step for RS full reads, if wanted, is a profile of `read-full` rs to divide
that ~110 us between store work, messaging and waiting for the replies.

