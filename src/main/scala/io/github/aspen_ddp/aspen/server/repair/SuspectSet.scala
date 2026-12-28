package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.ObjectId

import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** The objects of one store that aborted transactions, and may so have a copy here that is behind. An object is in the
  * set from the report that adds it until `cooldown` after its handling ended. Reports of it meanwhile are ignored, so
  * the cost of a hot object does not depend on how often it is reported.
  *
  * A report that finds the set full is dropped. An ignored or dropped report is not remembered: an object that really
  * blocks transactions goes on aborting them, and is reported again.
  *
  * `report` runs on the store's executor, so it takes constant time, and the set has no lock to wait for. Safe from any
  * thread.
  *
  * @param clock monotonic milliseconds
  * @param max the most objects in the set, those cooling down included
  */
final class SuspectSet(clock: () => Long, max: Int = 1024, cooldown: FiniteDuration = 10.seconds):

  import SuspectSet.*

  private val states = ConcurrentHashMap[ObjectId, State]()
  /** At least the size of `states`: an object's place is taken before it is added, and freed after it is removed */
  private val count = AtomicInteger(0)
  private val waiting = ConcurrentLinkedQueue[ObjectId]()
  /** In the order they expire. One whose object was added again before its removal is still here, but no longer in
    * `states`
    */
  private val cooling = ConcurrentLinkedQueue[Cooling]()
  private val removing = AtomicBoolean(false)

  /** Adds the object, to wait for its handling. False if it is in the set already or the set is full */
  def report(id: ObjectId): Boolean =
    removeExpired()
    val added = states.get(id) match
      case null => add(id)
      case c: Cooling => expired(c) && states.replace(id, c, InHand)
      case InHand => false
    if added then waiting.add(id)
    added

  /** The object reported first of those waiting. Its handling ends with `finished` */
  def next(): Option[ObjectId] = Option(waiting.poll())

  def hasWaiting: Boolean = !waiting.isEmpty

  /** Ends the handling of an object taken with `next`, and starts its cooldown */
  def finished(id: ObjectId): Unit =
    val c = Cooling(id, clock() + cooldown.toMillis)
    if states.replace(id, InHand, c) then cooling.add(c)

  def size: Int = count.get

  private[repair] def testingOnlyCooling: Int = cooling.size

  private def add(id: ObjectId): Boolean =
    if count.getAndUpdate(n => if n < max then n + 1 else n) >= max then
      false
    else if states.putIfAbsent(id, InHand) == null then
      true
    else
      count.decrementAndGet()
      false

  private def expired(c: Cooling): Boolean = clock() - c.until >= 0

  /** Removes up to `MaxRemovals` expired cooldowns: more than a report can add, so they do not pile up. One thread at a
    * time, so that the head looked at is the one taken. Another leaves it to that one
    */
  private def removeExpired(): Unit =
    if removing.compareAndSet(false, true) then
      try
        var left = MaxRemovals
        while left > 0 do
          val head = cooling.peek()
          if head != null && expired(head) then
            cooling.poll()
            if states.remove(head.id, head) then count.decrementAndGet()
            left -= 1
          else
            left = 0
      finally
        removing.set(false)

object SuspectSet:

  private val MaxRemovals = 2

  private sealed trait State
  /** Waiting, or being handled */
  private case object InHand extends State
  /** Compared by identity: an object may cool down more than once */
  private final class Cooling(val id: ObjectId, val until: Long) extends State
