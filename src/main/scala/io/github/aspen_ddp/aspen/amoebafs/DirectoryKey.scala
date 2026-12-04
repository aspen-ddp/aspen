package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyOrdering}

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/** The keys of a directory's content tree, which hold its entries in READDIR cookie order.
  *
  * An entry's key is its name's group cookie (`groupCookie`, 8 bytes big-endian) followed by its UTF-8 name, under
  * ByteArrayKeyOrdering. A group cookie is the first 54 bits of the name's SHA-256, never 0, shifted left by
  * `IndexBits`. An entry's READDIR cookie is its group cookie plus its index among the names of its group, in key
  * order. Names share a group only on a 54-bit hash collision, so cookies follow the name alone and stay valid while
  * other entries are inserted and deleted between READDIR calls. A listing resumes from a cookie by walking the tree
  * from its group's first possible key (`groupKey`), reading only what it returns.
  *
  * Cookies stay below 2^62, so nfs4j's v4 cookie offset (3) cannot overflow, and are never 0 ("start of listing").
  * Entries past the first `MaxGroupSize` of one group get no cookie and are not listed: that takes a 257-way
  * collision of 54-bit SHA-256 prefixes.
  */
object DirectoryKey:
  val IndexBits: Int = 8
  val MaxGroupSize: Int = 1 << IndexBits
  private val HashBits = 62 - IndexBits
  private val PrefixLength = 8

  val ordering: KeyOrdering = ByteArrayKeyOrdering

  def groupCookie(name: String): Long =
    val digest = java.security.MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8))
    val hash = ByteBuffer.wrap(digest).getLong >>> (64 - HashBits)
    (if hash == 0 then 1L else hash) << IndexBits

  def entryKey(name: String): Key =
    val nameBytes = name.getBytes(StandardCharsets.UTF_8)
    Key(ByteBuffer.allocate(PrefixLength + nameBytes.length).putLong(groupCookie(name)).put(nameBytes).array())

  /** The lowest key of the group holding `cookie`: a walk from it reaches every entry of that group and those after */
  def groupKey(cookie: Long): Key =
    Key(ByteBuffer.allocate(PrefixLength).putLong(cookie & ~(MaxGroupSize - 1L)).array())

  def groupOf(key: Key): Long = ByteBuffer.wrap(key.bytes, 0, PrefixLength).getLong

  def entryName(key: Key): String =
    new String(key.bytes, PrefixLength, key.bytes.length - PrefixLength, StandardCharsets.UTF_8)

  /** Assigns READDIR cookies to entries walked in key order from `groupKey(after)`, keeping those above `after`.
    * Stateful: one instance per walk.
    */
  class CookieAssigner(after: Long):
    private var group = -1L
    private var index = 0

    /** The cookie of `key`, the next key of the walk, if it is above `after` and within its group's limit */
    def apply(key: Key): Option[Long] =
      val g = groupOf(key)
      if g == group then
        index += 1
      else
        group = g
        index = 0
      if index < MaxGroupSize && (g | index) > after then Some(g | index) else None
