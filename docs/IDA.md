# Information Dispersal Algorithms (IDAs)

Every StoragePool has an Information Dispersal Algorithm, or IDA. The IDA decides how each object in the pool is
turned into the *slices* that the pool's DataStores hold, and how the object is put back together when it is read.
The IDA is fixed when the pool's pool group is created, so it is worth choosing carefully. This guide explains the
three IDAs Aspen offers, compares them, and then describes how each one encodes objects.

* [Choosing an IDA](#choosing-an-ida): the summary, for readers who only want the recommendation
* [Forward Error Correction](#a-primer-on-forward-error-correction) and
  [Reed-Solomon](#a-primer-on-reed-solomon): the background needed for the rest
* [How Each IDA Encodes Objects](#how-each-ida-encodes-objects): the details

## Choosing an IDA

| | Replication | ReedSolomon | RandomAccessReedSolomon |
|---|---|---|---|
| Storage efficiency | Poor: a full copy per store | Good for all object sizes | Good for objects above about 1-2 KiB (see [below](#object-size-and-randomaccessreedsolomon)) |
| Whole-object reads and writes | Yes | Yes | Yes |
| Appends | Yes | No | Yes |
| Byte-range reads | Yes | No | Yes |
| Ranged (partial) writes | Yes | No | Yes |
| KeyValue objects | Good | Acceptable for larger values | Poor |
| Encoding CPU cost | None | Moderate | Moderate |
| Ease of understanding | Trivial | Moderate | Moderate |

### Replication

Every DataStore holds a complete copy of every object. It is easy to reason about, costs no CPU to encode or decode,
and supports every operation Aspen offers: appends, byte-range reads and ranged writes all work because every store
already holds the bytes in question. Its weakness is storage efficiency, which is terrible: a five-way replicated
pool stores every byte five times, and survives far fewer failures than an erasure coded pool using a third of the
space (see the [example](#a-worked-comparison) below).

Use it for small pools, for metadata, for small KeyValue objects, and wherever simplicity outweighs disk space. The
bootstrap pool and metadata pools are typical candidates.

*Note*: If you're building an application based around processing data local to a storage node like 
Hadoop, using Replication may seem like an obvious choice. However, think carefully about whether you 
could better achieve your goal by using one of the erasure-coded algorithms as the primary storage
mechanism that maintains a copy elsewhere for local processing. That will almost always result in a
less expensive solution.

### ReedSolomon

Each object is split into `k` data slices (`k` being the pool's read threshold) and `width - k` parity slices are
computed from them. Any `k` of the `width` slices restore the object. Storage efficiency is good at every object
size: an object costs `width / k` times its size, plus one padding byte per slice.

Its weakness is operation support. Because the object is cut into `k` contiguous pieces whose length depends on the
object's total length, there is no stable mapping from a byte of the object to a position within a slice. Appends,
byte-range reads and ranged writes are therefore not supported: they fail with `AppendNotSupported`,
`RangeReadNotSupported` and `RangeWriteNotSupported`. Every update rewrites the whole object, and every read restores
the whole object.

Use it for objects that are written and read as a whole: index nodes, documents, images, messages, and other
immutable or rarely-updated blobs of any size. A good general-purpose choice is a width of 16, a read threshold of 10
and a write threshold of 12.

### RandomAccessReedSolomon

The same Reed-Solomon code, but the object is laid out across the slices in small *rows* rather than in `k`
contiguous pieces. Each byte of the object has a fixed position in a fixed slice no matter how long the object grows,
which gives RandomAccessReedSolomon the same operation support as Replication: appends and ranged writes send each
store only the few bytes of its slice that change, and byte-range reads fetch only the rows that hold the requested
bytes.

The price is that slices grow in whole cells (16 bytes by default), and even an empty object occupies one full row.
Small objects are therefore stored inefficiently, and a large object's storage efficiency matches ReedSolomon's only
once it reaches a few KiB. It is a poor choice for KeyValue objects, whose values are encoded one by one and are
usually small, and which can use none of the extra operations.

Use it for large, growing or partially updated data objects: file contents, virtual disk blocks, logs and journals.

### Object size and RandomAccessReedSolomon

A RandomAccessReedSolomon object wastes at most one row: up to `width * cellSize` stored bytes more than the same
object under ReedSolomon. Relative to the size of the object, that waste is at most `rowBytes / objectSize`, where
`rowBytes = k * cellSize` is the number of object bytes one row holds. The rule of thumb is:

* the waste is at most **10%** once an object is **10 rows** long, and
* at most **1%** once it is **100 rows** long.

For the recommended layout (width 16, read threshold 10) and the default cell size of 16 bytes, a row holds 160
bytes, so the waste falls below 10% at 1,600 bytes and below 1% at 16,000 bytes. The table shows the total bytes
stored across all stores divided by the object size (the *expansion*); the ideal for a 16/10 erasure code is 1.60x.
Three-way replication is included for scale.

| Object size | Replication, 3 copies | ReedSolomon 16/10 | RandomAccessReedSolomon 16/10, cell 16 | Worst case extra, cell 16 | RandomAccessReedSolomon 16/10, cell 64 | Worst case extra, cell 64 |
|---:|---:|---:|---:|---:|---:|---:|
| 8 B | 3.00x | 2.00x | 32.00x | very large | 128.00x | very large |
| 32 B | 3.00x | 2.00x | 8.00x | very large | 32.00x | very large |
| 100 B | 3.00x | 1.76x | 2.56x | very large | 10.24x | very large |
| 256 B | 3.00x | 1.62x | 2.00x | 63% | 4.00x | very large |
| 1,000 B | 3.00x | 1.62x | 1.79x | 16% | 2.05x | 64% |
| 1,600 B | 3.00x | 1.61x | 1.76x | 10% | 1.92x | 40% |
| 4,000 B | 3.00x | 1.60x | 1.66x | 4% | 1.79x | 16% |
| 16,000 B | 3.00x | 1.60x | 1.62x | 1% | 1.66x | 4% |
| 64,000 B | 3.00x | 1.60x | 1.60x | < 1% | 1.62x | 1% |
| 1,000,000 B | 3.00x | 1.60x | 1.60x | < 1% | 1.60x | < 1% |

The "worst case extra" columns are the bound `rowBytes / objectSize`: an object slightly larger than a row boundary
pays that much over the ideal, while one that ends exactly on a boundary pays nothing (an object of 152 bytes fills
its single 160 byte row, trailer included, and costs exactly what ReedSolomon does). Larger cells raise the size at
which the waste becomes negligible, in proportion to the cell size. They also enlarge the deltas that appends and
small edits send (see [Choosing the cell size](#choosing-the-cell-size)).

In short: if the objects in a pool are mostly over a few KiB, RandomAccessReedSolomon costs essentially nothing over
ReedSolomon and adds appends, range reads and ranged writes. If they are mostly a few hundred bytes or less, use
ReedSolomon or Replication.

### A worked comparison

Consider protecting 1 TB of large objects.

* **Replication, width 5, write threshold 4**: stores 5 TB. Writes keep working with 1 store down. A
  freshly written object survives the loss of 1 more of the stores that accepted it.
* **ReedSolomon, width 16, read threshold 10, write threshold 12**: stores 1.6 TB. Writes keep working with 4
  stores down, and a freshly written object survives the loss of 2 of the 12 stores that accepted it. An object
  written to all 16 survives the loss of any 6.

Erasure coding gives more protection for a third of the space. What it costs is CPU time for encoding and decoding,
reads that must contact `k` stores rather than any single one, and (for ReedSolomon) the loss of partial operations.
Note that for every IDA, reads need a majority of the stores to agree on an object's revision before the object's
current content is known, so replication's ability to restore from one copy does not reduce the number of stores a
read must hear from.

### What the IDA does not decide

The IDA describes how data is laid out; it does not make an application use the extra operations. An application
written to rewrite whole objects gains nothing from RandomAccessReedSolomon. Conversely, an application that relies
on appends or ranged writes must allocate its objects from Replication or RandomAccessReedSolomon pools. Allocation
groups normally accept only members with exactly the group's IDA, which keeps an application's objects in pools with
the capabilities it expects (see "Allocation Group IDA Policy" in the [Usage Guide](UsageGuide.md)).

Pool limits on object size are also derived from the IDA. See
[Object Size Limits](Architecture.md#object-size-limits) in the Architecture document.

## A Primer on Forward Error Correction

Forward Error Correction (FEC) is the practice of adding carefully computed redundancy to data *before* it is stored
or sent, so that the receiver can repair damage on its own without asking for the data again. It is everywhere:

* **Audio CDs** use a scheme called Cross-Interleaved Reed-Solomon Coding. A scratch that wipes out a few thousand
  consecutive bits is spread by the interleaving across many separate code words, each of which loses only a little
  and repairs itself. This is why a scratched CD usually still plays perfectly. DVDs and Blu-ray discs use the same
  idea.
* **QR codes** carry Reed-Solomon parity. Depending on the error correction level the code was printed with, roughly
  7%, 15%, 25% or 30% of it can be torn, smudged or covered (often by a logo placed in the middle on purpose) and it
  still scans.
* **Space probes** such as Voyager send their data over enormous distances with error correcting codes, since a
  retransmission request would take hours to arrive.
* **Storage systems**: RAID 5 and RAID 6 arrays, and nearly every large cloud object store, use erasure codes to
  survive failed disks while storing far less than multiple full copies.
* **Networks**: digital television, Wi-Fi, mobile networks, DSL and satellite links all correct transmission errors
  this way.

There are two kinds of damage. An *error* is data that has been changed and must first be located before it can be
fixed. An *erasure* is data that is known to be missing: the disk that failed, the network packet that never
arrived. Erasures are much easier to correct. A code that adds `m` symbols of redundancy can correct up to `m`
erasures, but only `m / 2` errors.

Aspen deals only with erasures. A DataStore either returns its slice of an object or it does not, and the client
always knows which slices it has, so the IDA never needs to locate damaged bytes. Codes used this way are called
*erasure codes*. Both of Aspen's ReedSolomon IDAs are erasure codes, and Replication is the simplest erasure code of
all: `width - 1` copies of redundancy, any one of which replaces the original.

The simplest true erasure code is single parity, the basis of RAID 5. Take two blocks `A` and `B` and store a third,
`P = A XOR B`. Lose any one of the three and the XOR of the other two recreates it: `A = P XOR B`, `B = P XOR A`.
Three blocks are stored for two blocks of data (1.5x), and any one may be lost. Reed-Solomon generalizes this to any
number of parity blocks.

## A Primer on Reed-Solomon

Reed-Solomon codes rest on a fact familiar from school algebra: **a polynomial of degree `k - 1` is fully determined
by any `k` of its points**. Two points determine a line, three determine a parabola, and so on.

Suppose there are `k` values to protect. Treat them as the coefficients of a polynomial of degree `k - 1` (or,
equivalently, as the polynomial's values at `k` chosen points). Evaluate that polynomial at `width` distinct points
and store one evaluation in each slice. Any `k` of those slices are `k` points on the polynomial, which is enough to
recover it, and with it the original `k` values. Lose any `width - k` slices and nothing is lost.

Two refinements turn this into a practical code:

* **Finite field arithmetic.** Ordinary arithmetic would make the evaluations larger than the inputs. Reed-Solomon
  instead computes in a finite field with 256 elements, written GF(2^8), in which every byte is a number. Addition is
  XOR, multiplication is done with small lookup tables, and every result is again exactly one byte. Every slice is
  therefore exactly as long as one data piece, and the RAID 5 parity above is simply the special case with one
  parity slice.
* **Systematic form.** The evaluation points are chosen, by arranging the code as a matrix, so that the first `k`
  slices are the data itself, unchanged, and only the remaining `width - k` slices hold computed parity. Reading an
  object whose `k` data slices are all available needs no decoding at all: the pieces are simply concatenated.

In matrix form, encoding multiplies the `k` data pieces by a `width x k` matrix whose top `k x k` part is the identity
matrix:

```text
  | 1 0 0 |            | D0 |
  | 0 1 0 |   | D0 |   | D1 |
  | 0 0 1 | x | D1 | = | D2 |   <- data slices, stored as is
  | a b c |   | D2 |   | P0 |
  | d e f |            | P1 |   <- parity slices
```

Any `k` rows of the matrix are invertible. To decode, take the rows for whichever `k` slices are available, invert
that `k x k` matrix, and multiply it by those slices to get the data back. Codes with this "any `k` of `width`"
property are called *Maximum Distance Separable*: no code can tolerate more lost slices for the same amount of stored
data.

Two properties of the code matter for what follows:

1. **It works byte by byte.** Byte `j` of each parity slice depends only on byte `j` of each data slice. Slices can
   be any length, and a range of byte positions can be encoded or decoded without touching the rest.
2. **It is linear.** `encode(X XOR Y) = encode(X) XOR encode(Y)`. To change some bytes of an object, it suffices to
   encode the *difference*, the XOR of the old and new bytes, and XOR each encoded difference into the matching
   slice. Unchanged bytes have a difference of zero, which encodes to zero and changes nothing. This is how
   RandomAccessReedSolomon updates slices without rewriting them.

Aspen's ReedSolomon IDAs use the [Backblaze JavaReedSolomon](https://github.com/Backblaze/JavaReedSolomon) library
for the field arithmetic and matrix work. A pool's width is limited to 127 slices.

## How Each IDA Encodes Objects

In the descriptions below, `k` is the pool's read threshold, `width` its number of DataStores, and slice `i` is the
slice held by the store at index `i` of the pool, also called the slice's *encoding index*.

### Replication

Each slice is the object, byte for byte. A whole-object read restores from any one slice once a majority of the
stores agree on the object's revision. A range read returns the requested bytes of a slice. An append or ranged write
sends every store the bytes that change, and each store applies them to its copy.

The read threshold of Replication is always a majority of the width. The pool's restore threshold is 1, but that only
means any single copy can supply the content once the current revision is known.

### ReedSolomon

Given an object of `n` bytes, ReedSolomon:

1. Pads the object to an exact multiple of `k` bytes, always adding at least one byte. Every padding byte holds the
   padding count `k - (n % k)`, a value between 1 and `k` (the scheme PKCS#7 uses).
2. Cuts the padded object into `k` contiguous, equally sized pieces of `n / k + 1` bytes. These are the data slices,
   at encoding indices 0 to `k - 1`.
3. Computes `width - k` parity slices from them.

For example, with `k = 3` and a 30 byte object (padding 3 bytes of value 3, slices of 11 bytes):

```text
object bytes:  0 ........ 10 | 11 ........ 21 | 22 ...... 29 + 3 pad bytes
               ---------------------------------------------------------
slice 0:       bytes  0 - 10
slice 1:       bytes 11 - 21
slice 2:       bytes 22 - 29, 03 03 03
slices 3+:     parity
```

To restore, the client gathers any `k` slices, reconstructs any missing data slices, concatenates them, and reads the
last byte of slice `k - 1` to learn how many padding bytes to remove.

This layout is compact, but the slice length, and therefore the position of every byte, depends on the object's
length. Append 3 bytes to the example and the slices become 12 bytes long: byte 11 moves from slice 1 to slice 0, and
every slice of the object changes. That is why ReedSolomon supports only whole-object reads and writes.

### RandomAccessReedSolomon

RandomAccessReedSolomon arranges the object so that each byte always lands at the same place. It treats the object
as a *stream*: the object's bytes, then zeros, and finally an 8 byte length trailer at the very end of the stream. The
stream is divided into *rows* of `k * cellSize` bytes, and each row is divided into `k` *cells* of `cellSize` bytes.
Cell `i` of every row goes to data slice `i`, so each data slice is a column of cells, one per row. The parity slices
are computed over each row's cells. The number of rows is the smallest that holds the object and the trailer.

For example, with `k = 3`, a cell size of 8 (so 24 byte rows) and a 30 byte object, the object and its trailer need
two rows:

```text
              slice 0          slice 1          slice 2          slices 3+
row 0:    [ bytes  0 - 7 ] [ bytes  8 - 15 ] [ bytes 16 - 23 ]   parity of row 0
row 1:    [ bytes 24 - 29,  [ zeros         ] [ length = 30   ]   parity of row 1
              zeros       ]
```

Byte `p` of the object always lives in data slice `(p % rowBytes) / cellSize`, at slice offset
`(p / rowBytes) * cellSize + p % cellSize`, regardless of how long the object is. Every slice has the same length: a
whole number of cells.

**Appends.** To append to an object whose length `n` is known, the client builds the change as an XOR delta: the new
bytes at their stream positions, plus the old trailer XOR the new trailer (which clears the old length and writes the
new one, possibly in a new row). Only the rows from the one holding byte `n` to the new final row are affected. The
client encodes just those rows and sends each store its cells of the encoded delta, which the store XORs into its
slice, extending it if new rows were added. Thanks to linearity the parity slices stay correct. Appending 10 bytes to
the example touches only row 1: each store, data and parity alike, receives one 8 byte cell (the delta for bytes 30 -
31, for bytes 32 - 39, for the trailer, and the parity of those), while row 0 is neither sent nor read. Each store also
checks that its slice still has the length the client expected, and the store holding the trailer checks the old
trailer too, so an append computed from a stale length cannot corrupt the object.

**Range reads.** To read bytes `[offset, offset + length)` the client works out which rows hold them, and asks each
store for the same slice window covering those rows. Restoring `k` windows produces just those rows. When the window
reaches the end of the object it includes the final row, whose trailer gives the object's exact length so the zero
fill can be trimmed. A slice's length alone does not tell the client how long the object is, because the last row is
zero filled, so learning the length (to read the tail of the object, or to append) costs one extra cell from each
store read.

**Ranged writes.** Overwriting bytes in place works like an append. For each run of adjacent affected rows the client
encodes the XOR of the old and new bytes (and, if the object grows, the trailer change), and each store receives only
the non-zero part of its cells. Changing 1 byte of a 1 GiB object sends at most one cell to each store.

**Full reads and writes** behave like ReedSolomon's: the whole object is scattered into rows and encoded, and the
whole set of slices is restored and gathered.

#### Choosing the cell size

The cell size is set when the pool group is created (`--cell-size`, default 16, minimum 8 so the trailer fits in one
cell). It trades space against CPU:

* Each object wastes up to a row of space, `width * cellSize` bytes in total, so small cells suit small objects. See
  the table [above](#object-size-and-randomaccessreedsolomon).
* An append or edit sends each store whole cells, so small cells keep the network traffic of small updates low.
* Larger cells mean fewer, larger copies when scattering and gathering, which is somewhat faster for large reads and
  writes.

Benchmarks at `k = 10` found 16 byte cells used a quarter of the storage of 64 byte cells for objects under 256
bytes, and about half the network traffic for small appends and edits, while costing only a few percent elsewhere.
That is why 16 is the default. Increase it only for pools whose objects are all large and are mostly read and written
as a whole.

### KeyValue objects

KeyValue objects are not encoded as a single blob. Each store's slice of a KeyValue object holds, for every entry:

* the entry's revision and timestamp (24 bytes),
* the key, in full,
* that store's slice of the entry's value, produced by encoding the value with the pool's IDA on its own.

The object's minimum and maximum keys are also stored in full, and its left and right pointers are encoded like
values. Every store holds every key in full, so that each store can evaluate requirements on keys by itself.

The keys and per-entry metadata are therefore effectively replicated `width` times whatever the IDA, and only the
values benefit from erasure coding. Values are also often small: pointers, counters, short records. For a 16 byte key
and a 40 byte value, the bytes stored across all stores for one entry are roughly:

| Pool | Bytes for one entry |
|---|---:|
| Replication, width 3 | 246 |
| Replication, width 5 | 410 |
| ReedSolomon 16/10 | 752 |
| RandomAccessReedSolomon 16/10, cell 16 | 928 |

With a 1,000 byte value the order reverses for the erasure codes (ReedSolomon 2,288 bytes, RandomAccessReedSolomon
2,464, against 3,126 for three-way replication), as the values dominate. Hence:

* For KeyValue objects with small entries, **Replication is the most compact IDA as well as the simplest.**
* ReedSolomon pays off only once values are large compared with their keys and the 24 bytes of per-entry metadata.
* RandomAccessReedSolomon adds a minimum of one cell per store to every value, and none of its extra operations
  apply to KeyValue objects. It is a poor choice for them.
