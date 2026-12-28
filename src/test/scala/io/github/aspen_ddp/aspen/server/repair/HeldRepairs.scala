package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.ObjectId

import scala.concurrent.{Future, Promise}

/** Repairs that stay open until the test ends them */
class HeldRepairs:
  private var open: Map[ObjectId, Promise[Unit]] = Map()
  private var waiting: List[(Int, Promise[Unit])] = Nil
  private var most = 0
  private var starts: Vector[ObjectId] = Vector()

  /** Begins one, which ends with the result */
  def hold(id: ObjectId): Future[Unit] =
    val p = Promise[Unit]()
    val reached = synchronized:
      starts = starts :+ id
      open = open.updated(id, p)
      most = math.max(most, open.size)
      val (ready, rest) = waiting.partition(_._1 <= starts.size)
      waiting = rest
      ready
    reached.foreach(_._2.success(()))
    p.future

  /** Completes once `n` repairs have begun in all */
  def begun(n: Int): Future[Unit] = synchronized:
    if starts.size >= n then
      Future.unit
    else
      val p = Promise[Unit]()
      waiting = (n, p) :: waiting
      p.future

  def started: Vector[ObjectId] = synchronized(starts)
  def inFlight: Int = synchronized(open.size)
  def mostAtOnce: Int = synchronized(most)

  /** Ends the repair begun first of those open */
  def endOne(): Unit =
    val p = synchronized:
      val id = starts.find(open.contains).get
      val held = open(id)
      open -= id
      held
    p.success(())

  def endAll(): Unit = while inFlight > 0 do endOne()
