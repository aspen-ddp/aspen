package org.aspen_ddp.aspen.amoebafs

import java.nio.ByteBuffer

case class Timespec(seconds: Long, nanoseconds: Int) {
  def size: Int = 12
  def encodeInto(bb: ByteBuffer): Unit = {
    bb.putLong(seconds)
    bb.putInt(nanoseconds)
  }
  def max(other: Timespec): Timespec = if Timespec.ordering.gteq(this, other) then this else other
  def millis: Long = seconds * 1000 + nanoseconds / 1_000_000
}

object Timespec {

  def apply(bb: ByteBuffer): Timespec = {
    val sec = bb.getLong()
    val nsec = bb.getInt()
    new Timespec(sec, nsec)
  }

  /** Floor division keeps nanoseconds in [0, 1e9) for times before the epoch */
  def apply(millis: Long): Timespec =
    Timespec(Math.floorDiv(millis, 1000L), (Math.floorMod(millis, 1000L) * 1_000_000L).toInt)

  private val ordering: Ordering[Timespec] = Ordering.by(t => (t.seconds, t.nanoseconds))

  def now: Timespec = Timespec(System.currentTimeMillis())
}
