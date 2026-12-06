package io.github.aspen_ddp.aspen.server.store

import java.nio.{BufferUnderflowException, ByteBuffer}

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteRanges, Key, KeyRange, KeySet, MetadataOnly, ObjectType, ReadType}
import io.github.aspen_ddp.aspen.common.util.Varint

/** Reduces a store's object data to just what a partial read asked for.
  *
  * MetadataOnly reads return no data. KeyValue objects read with KeySet or KeyRange are reduced; the
  * object's min, max, left, and right are always kept. Data objects read with ByteRanges are clipped to the
  * requested part of the slice. Everything else is returned unchanged.
  *
  * KeyValue reductions walk the encoded node once (format: KVObjectState.encode) without decoding it: the header
  * (mask, min, max, left, right) is copied verbatim and the matching entries' stored bytes follow in stored order, so
  * stores holding identical bytes return identical bytes. The result decodes to what decoding the node, filtering its
  * content and re-encoding would give, and a malformed node fails with the exception KVObjectState.decode throws.
  *
  * A store answers from its ObjectState (`filter(os, readType)`): a KeySet read of a KeyValue object is then answered
  * from the decoded `kvState` by map lookups, costing the keys requested rather than a walk of the node.
  */
object PartialRead:

  /** `filter` for a store's object state. A KeySet read of a non-empty KeyValue object is answered from `kvState`:
    * the header bytes of `os.data` followed by the present requested keys' entries, in the request's order (repeats
    * dropped). This relies on `os.data` being `kvState.encode()` (every change to kvState re-encodes data), so each
    * entry has its stored bytes, and the reply decodes to what the byte filter returns. Every store gets the same
    * request, so stores holding the same entries still return identical bytes. Other reads use the byte filter.
    */
  def filter(os: ObjectState, readType: ReadType): Option[DataBuffer] =
    (os.kvState, readType) match
      case (Some(kvs), rt: KeySet) if os.objectType == ObjectType.KeyValue && !os.data.isEmpty =>
        Some(lookup(os.data, kvs, rt))
      case _ => filter(os.objectType, os.data, readType)

  private def lookup(data: DataBuffer, kvs: KVObjectState, rt: KeySet): DataBuffer =
    val bb = data.asReadOnlyBuffer()
    val base = bb.position()
    val headerLength = skipHeader(bb) - base
    val found = rt.keys.distinct.flatMap(key => kvs.content.get(key).map(key -> _))
    var size = headerLength + Varint.getUnsignedIntEncodingLength(found.size)
    found.foreach((key, vs) => size += KVObjectState.entrySize(key, vs.value))
    val out = ByteBuffer.allocate(size)
    out.put(0, bb, base, headerLength)
    out.position(headerLength)
    Varint.putUnsignedInt(out, found.size)
    found.foreach { (key, vs) =>
      out.putLong(vs.revision.lastUpdateTxUUID.getMostSignificantBits)
      out.putLong(vs.revision.lastUpdateTxUUID.getLeastSignificantBits)
      out.putLong(vs.timestamp.asLong)
      Varint.putUnsignedInt(out, key.bytes.length)
      out.put(key.bytes)
      Varint.putUnsignedInt(out, vs.value.bytes.length)
      out.put(vs.value.bytes)
    }
    out.flip()
    DataBuffer(out)

  /** Moves bb past the header (mask, min, max, left, right) of a non-empty node and returns its position */
  private def skipHeader(bb: ByteBuffer): Int =
    val mask = bb.get()
    var bit = 0
    while bit < 4 do
      if (mask & (1 << bit)) != 0 then
        skip(bb, Varint.getUnsignedInt(bb))
      bit += 1
    bb.position()

  def filter(objectType: ObjectType.Value, data: DataBuffer, readType: ReadType): Option[DataBuffer] =
    (objectType, readType) match
      case (_, _: MetadataOnly) => None

      case (ObjectType.KeyValue, rt: KeySet) =>
        Some(reduce(data, keySetMatcher(rt)))

      case (ObjectType.KeyValue, rt: KeyRange) =>
        Some(reduce(data, (bb, start, length) =>
          val key = Key(keyBytes(bb, start, length))
          rt.ordering.compare(key, rt.minimum) >= 0 && rt.ordering.compare(key, rt.maximum) <= 0
        ))

      case (ObjectType.Data, rt: ByteRanges) =>
        Some(concat(rt.pieces(data.size).map((start, end) => data.slice(start, end - start))))

      case _ => Some(data)

  /** Concatenates the parts with a single allocation. A lone non-empty part is returned as is (a zero-copy view).
    * Throws IllegalStateException when the combined size would not fit in a DataBuffer.
    */
  private def concat(parts: List[DataBuffer]): DataBuffer =
    parts.filter(!_.isEmpty) match
      case Nil => DataBuffer()
      case single :: Nil => single
      case nonEmpty =>
        val total = nonEmpty.foldLeft(0L)(_ + _.size.toLong)
        if total > Int.MaxValue then
          throw new IllegalStateException(s"ByteRanges read of $total bytes exceeds the maximum of ${Int.MaxValue}")
        val bb = java.nio.ByteBuffer.allocate(total.toInt)
        nonEmpty.foreach(part => bb.put(part.asReadOnlyBuffer()))
        bb.flip()
        DataBuffer(bb)

  /** Whether the key stored at [start, start + length) of the node's buffer is wanted. Must not move the buffer */
  private type Matcher = (ByteBuffer, Int, Int) => Boolean

  private def keyBytes(bb: ByteBuffer, start: Int, length: Int): Array[Byte] =
    val arr = new Array[Byte](length)
    bb.get(start, arr)
    arr

  /** Up to this many distinct wanted keys are compared in place; more are looked up in a hash set */
  private val InPlaceKeys = 8

  private def keySetMatcher(rt: KeySet): Matcher =
    val wanted = rt.keys.distinct
    if wanted.isEmpty then
      (_, _, _) => false
    else if wanted.size <= InPlaceKeys then
      val keys = wanted.map(k => ByteBuffer.wrap(k.bytes)).toArray
      var view: ByteBuffer = null // a movable view of the node's buffer, made once per filter call
      (bb, start, length) =>
        var found = false
        var i = 0
        while !found && i < keys.length do
          val k = keys(i)
          if k.remaining() == length then
            if view == null then
              view = bb.duplicate()
            view.limit(start + length).position(start)
            found = view.mismatch(k) == -1
          i += 1
        found
    else
      val set = new java.util.HashSet[Key](wanted.size * 2)
      val lengths = new java.util.BitSet()
      wanted.foreach { k =>
        set.add(k)
        lengths.set(k.bytes.length)
      }
      (bb, start, length) => lengths.get(length) && set.contains(Key(keyBytes(bb, start, length)))

  /** Moves bb past n bytes, failing as KVObjectState.decode does when reading them would: a negative length cannot
    * be allocated and a length past the buffer underflows
    */
  private def skip(bb: ByteBuffer, n: Int): Unit =
    if n < 0 then
      throw new NegativeArraySizeException(n.toString)
    if n > bb.remaining() then
      throw new BufferUnderflowException
    bb.position(bb.position() + n)

  /** The node reduced to its header and the entries `wanted` accepts, in one pass over its encoded bytes */
  private def reduce(data: DataBuffer, wanted: Matcher): DataBuffer =
    if data.isEmpty then
      KVObjectState.encode(None, None, None, None, Map())
    else
      val bb = data.asReadOnlyBuffer()
      val base = bb.position()
      val headerLength = skipHeader(bb) - base
      val count = Varint.getUnsignedInt(bb)

      // Matching entries as [start, end) pairs of bb positions, adjacent ones merged
      var ranges = new Array[Int](16)
      var nranges = 0
      var matched = 0
      var entryBytes = 0
      var i = 0
      while i < count do
        val start = bb.position()
        skip(bb, 16 + 8) // revision, timestamp
        val keyLength = Varint.getUnsignedInt(bb)
        val keyStart = bb.position()
        skip(bb, keyLength)
        skip(bb, Varint.getUnsignedInt(bb))
        if wanted(bb, keyStart, keyLength) then
          val end = bb.position()
          matched += 1
          entryBytes += end - start
          if nranges > 0 && ranges(2 * nranges - 1) == start then
            ranges(2 * nranges - 1) = end
          else
            if 2 * nranges == ranges.length then
              ranges = java.util.Arrays.copyOf(ranges, ranges.length * 2)
            ranges(2 * nranges) = start
            ranges(2 * nranges + 1) = end
            nranges += 1
        i += 1

      val out = ByteBuffer.allocate(headerLength + Varint.getUnsignedIntEncodingLength(matched) + entryBytes)
      out.put(0, bb, base, headerLength)
      out.position(headerLength)
      Varint.putUnsignedInt(out, matched)
      var r = 0
      while r < nranges do
        val start = ranges(2 * r)
        val length = ranges(2 * r + 1) - start
        out.put(out.position(), bb, start, length)
        out.position(out.position() + length)
        r += 1
      out.flip()
      DataBuffer(out)
