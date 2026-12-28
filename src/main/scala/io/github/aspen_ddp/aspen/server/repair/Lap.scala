package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key}

import scala.collection.immutable.SortedSet

/** One store's way through its entries in one tree, over as many scans as it takes. Each scan's walk is a part of the
  * lap and starts where the part before it stopped. A part that reaches the last entry finishes the lap, and the next
  * one starts at `min`. Kept in memory only: a lost position just starts a new lap.
  *
  * Safe from any thread.
  *
  * @param min where a lap starts, at or below the first entry's key
  */
final class Lap(min: Key):

  /** The latest part. None before the lap's first */
  private var latest: Option[Lap.Part] = None
  private var touched: Set[Key] = Set()

  /** The lap's next part. The parts before it move the lap no more, whatever work of theirs is still to end */
  def start(): Lap.Part = synchronized:
    val part = Lap.Part(latest.flatMap(_.next).getOrElse(min))
    latest = Some(part)
    part

  /** Records the deferral keys of an entry seen in this lap, whether by the walk or out of its order */
  def touch(keys: Iterable[Key]): Unit = synchronized { touched ++= keys }

  /** Ends the lap: the next part starts at `min`. Returns the keys touched in it. One touched at the same time is
    * either among them or belongs to the next lap
    */
  def finish(): Set[Key] = synchronized:
    val keys = touched
    touched = Set()
    latest = None
    keys

object Lap:

  /** One walk's part of a lap.
    *
    * @param from the key the walk starts at, inclusive
    */
  final class Part private[Lap](val from: Key):

    private var open: SortedSet[Key] = SortedSet()(using ByteArrayKeyOrdering)
    private var highest: Option[Key] = None
    private var hasWalked = false
    private var hasReached = false

    /** The walk is about to read the tree */
    def walking(): Unit = synchronized { hasWalked = true }

    /** The walk has come to an entry, whether or not work on it starts */
    def reached(): Unit = synchronized { hasReached = true }

    /** Work on the entry `key` starts */
    def begin(key: Key): Unit = synchronized:
      open += key
      if highest.forall(ByteArrayKeyOrdering.compare(_, key) < 0) then highest = Some(key)

    /** The entry `key` is handled: its work has ended, whatever came of it, or it has got far enough that no later part
      * need start at it
      */
    def done(key: Key): Unit = synchronized { open -= key }

    /** Where the part after this one starts: the lowest key begun and not done, else just after the last one done, else
      * `from`. None, for the lap's `min`, if the walk has read the tree and reached no entry: its read failed, or hangs
      * still. The entries further on may be out of reach for long, and those before `from` must not wait for them
      */
    private[Lap] def next: Option[Key] = synchronized:
      open.headOption
        .orElse(highest.map(key => Key(key.bytes :+ 0.toByte)))
        .orElse(Option.when(hasReached || !hasWalked)(from))
