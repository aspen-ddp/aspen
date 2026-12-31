package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.buffer.{ByteBuf, ByteBufAllocator}
import io.netty.channel.{ChannelFuture, ChannelFutureListener, ChannelHandler, ChannelHandlerContext,
  ChannelInboundHandlerAdapter, ChannelOption, EventLoop, WriteBufferWaterMark}
import io.netty.handler.codec.quic.{QuicChannel, QuicDatagramExtensionEvent, QuicStreamChannel, QuicStreamType}
import io.netty.util.concurrent.{Future as NFuture, Promise}
import io.github.aspen_ddp.aspen.common.network.implementations.quic.QuicMessageCodec.Encoded
import scribe.Logging

import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal

/** The send side of one QUIC connection: a lock-free handoff from caller threads to the connection's event loop,
  * a bounded pre-handshake queue, and unidirectional streams: a round-robin pool for large messages and one stream for
  * small ones (`Encoded.isSmall`), so that a small message never waits behind large ones. A small message goes on the
  * pool only when the small-message stream is full.
  *
  * Every message goes on a stream, which QUIC retransmits. Datagrams are not: a lost one waits for Aspen's own
  * retries, seconds later, and loss is not rare even on loopback, where bursts overflow the receive buffer. Only
  * keepalives, which carry nothing, are datagrams.
  *
  * Nothing is ever queued to avoid a drop. A message is dropped (released, counted in `drops`, logged as a warning
  * with rate limiting) when the connection's send budget (see `QuicConfig`, shared with the other connections
  * through `sendBudget`) or the pre-handshake bound is exceeded, when no stream is writable, when its write fails, or
  * when the connection closes before it is written.
  *
  * All methods except those marked "any thread" must run on `loop`. `loop` must be the event loop of the
  * `QuicChannel` later passed to `attach`.
  *
  * Datagram support, needed for keepalives, is learned from Netty's `QuicDatagramExtensionEvent`, which
  * `pipelineHandler` records. On an
  * outbound connection `attach`, called from the connect future, installs it in time: Netty completes the connect
  * promise and then fires the event in the same call. On an inbound connection the event fires before
  * `channelActive`, so the owner must add `pipelineHandler` to the `QuicChannel` pipeline at channel init.
  *
  * Liveness hooks (all on `loop`): `onActive` runs once the connection is attached and the pre-handshake queue
  * has been written, which is where the owner sends its initial heartbeat and starts keepalive (`startKeepalive`).
  * The keepalive timer is cancelled when the connection closes.
  *
  * @param peerClient whether the connection is between two clients (see `QuicNet`). An unreachable or slow client is an
  *                   ordinary event, so what is lost or delayed on it is logged at debug
  */
final class QuicConnection(val loop: EventLoop,
                           config: QuicConfig,
                           onClosed: QuicConnection => Unit,
                           onActive: QuicConnection => Unit = _ => (),
                           sendBudget: SendBudget = null,
                           val peerClient: Boolean = false) extends Logging:
  import QuicConnection.*

  private val pool = if sendBudget != null then sendBudget else new SendBudget(config.sendBudgetBytes)
  private val floor = config.connectionFloorBytes
  private val ceiling = config.connectionCeilingBytes
  private val nStreams = config.streamsPerConnection
  private val streamHighWater = math.max(1L, ceiling / nStreams).min(Int.MaxValue.toLong).toInt
  private val streamWaterMark = new WriteBufferWaterMark(streamHighWater / 2, streamHighWater)

  // ---- Shared between threads ----------------------------------------------------------------------------------
  private val handoff = new ConcurrentLinkedQueue[AnyRef]()
  private val queuedBytes = new AtomicLong(0)
  private val drainScheduled = new AtomicBoolean(false)
  private val dropCount = new AtomicLong(0)
  private val dropsSinceLog = new AtomicLong(0)
  private val lastDropLog = new AtomicLong(System.nanoTime() - DropLogIntervalNanos)
  private val drainCount = new AtomicLong(0)
  @volatile private var closed = false
  @volatile private var drainedCount = 0L
  @volatile private var pendingTotal = 0L
  @volatile private var maxPending = 0L

  // ---- Loop-owned ----------------------------------------------------------------------------------------------
  @volatile private var channel: QuicChannel = null // written on the loop; read off-loop only for drop logging
  private var active = false // attached and the pre-handshake queue has been written
  @volatile private var activated = false // set after onActive has returned; read by isActive
  private val preHandshake = new java.util.ArrayDeque[AnyRef]()
  private var preHandshakeBytes = 0L
  private var maxDatagramLength = -1 // -1: the peer has not announced datagram support, so keepalives can't be sent
  // The large-message pool, then the small-message stream
  private val slots = Array.tabulate(nStreams + 1)(new Slot(_))
  private val smallSlot = nStreams
  private val delayReport = new StreamDelayReport((0 until nStreams).map(i => s"stream $i") :+ "small-message stream",
    StreamDelayReport.PeriodNanos, StreamDelayReport.bounds(nStreams))
  private var cursor = 0
  private val inFlight = new java.util.HashSet[ChannelFuture]()
  private val waitingBarriers = new java.util.HashSet[Promise[Void]]()
  private val touchedStreams = new java.util.ArrayList[QuicStreamChannel](nStreams + 1)
  private var lastWriteNanos = System.nanoTime() // last outbound stream write or keepalive
  private var keepaliveNanos = 0L // 0: keepalive not started
  private var keepaliveTask: NFuture[?] = null

  /** Tests only: the allocator of the streams this connection opens from now on (Netty's default when null) */
  private[quic] var streamAllocatorForTests: ByteBufAllocator = null

  private val drainTask: Runnable = () => drain()
  private val activateTask: Runnable = () => activate()

  /** Records the peer's datagram support. See the class doc for where it must be installed. */
  val pipelineHandler: ChannelHandler = new ChannelInboundHandlerAdapter:
    override def userEventTriggered(ctx: ChannelHandlerContext, evt: Any): Unit =
      evt match
        case e: QuicDatagramExtensionEvent => maxDatagramLength = e.maxLength()
        case _ => ()
      ctx.fireUserEventTriggered(evt)

  // ==============================================================================================================
  // Any thread
  // ==============================================================================================================

  /** Hands `enc` to the loop. Any thread. Returns false if it was dropped (and released): over budget or closed. */
  def submit(enc: Encoded): Boolean =
    if closed then
      drop(enc, "connection closed")
      false
    else if !reserve(enc.size) then
      drop(enc, "send budget exceeded")
      false
    else
      handoff.add(enc)
      scheduleDrain()
      if closed then
        // Raced with close, which may already have emptied the queue. Whoever polls an item releases it.
        releaseHandoff()
        false
      else
        true

  /** Any thread. Completes when every write submitted before it has completed or been dropped. */
  def postBarrier(): NFuture[Void] =
    val p = loop.newPromise[Void]()
    if closed then
      p.trySuccess(null)
    else
      handoff.add(new Barrier(p))
      scheduleDrain()
      if closed then
        releaseHandoff()
    p

  /** Any thread */
  def isClosed: Boolean = closed

  /** The attached `QuicChannel`, or null before `attach`. Read it on `loop`. */
  private[quic] def attachedChannel: QuicChannel = channel

  /** Any thread. True once `onActive` has returned; stays true after close. */
  def isActive: Boolean = activated

  /** Any thread. Messages dropped so far. */
  def drops: Long = dropCount.get()

  /** Times the drain task has run */
  private[quic] def drainExecutions: Long = drainCount.get()

  /** Messages and barriers taken off the handoff queue by the loop */
  private[quic] def drainedItems: Long = drainedCount

  /** Bytes written to streams whose write futures have not completed yet */
  private[quic] def pendingStreamBytes: Long = pendingTotal

  /** The most bytes ever pending on a single stream, sampled after each stream write */
  private[quic] def maxPendingStreamBytes: Long = maxPending

  /** What a message of `size` bytes counts against the send budget while it is handed off, and against the
    * pre-handshake bound: its size, capped at the per-stream high-water mark.
    *
    * The cap is there because the loop drains the handoff only when it is next scheduled, so back-to-back submits from
    * one thread see their predecessors still queued. Uncapped, a second message at least as large as the budget would
    * be dropped on an idle connection whose streams could each take one. Capped, `nStreams` such messages fit, which
    * is what the stream pool can accept (each stream takes one message past its high-water mark); the per-stream
    * high-water mark then governs drops. Queued messages only reference the sender's buffers.
    */
  private def charge(size: Long): Long = math.min(size, streamHighWater.toLong)

  /** Whether a connection using `used` bytes may take another message: below its floor, or below its ceiling while
    * the shared budget has room. The check comes before the charge, so usage overshoots by at most one message.
    * Any thread.
    */
  private def admits(used: Long): Boolean = used < floor || (used < ceiling && pool.hasRoom)

  /** Charges a message to the handoff, and to the shared budget, if the connection admits it */
  private def reserve(size: Long): Boolean =
    val c = charge(size)
    var done = false
    var ok = false
    while !done do
      val cur = queuedBytes.get()
      if !admits(cur + pendingTotal) then
        done = true
      else if queuedBytes.compareAndSet(cur, cur + c) then
        pool.add(c)
        ok = true
        done = true
    ok

  /** Returns a message's handoff charge. Any thread. */
  private def unreserve(size: Long): Unit =
    val c = charge(size)
    queuedBytes.addAndGet(-c)
    pool.add(-c)

  private def scheduleDrain(): Unit =
    if drainScheduled.compareAndSet(false, true) then
      try
        loop.execute(drainTask)
      catch
        case _: RejectedExecutionException =>
          // The loop is gone, so nothing will ever drain. Behave as closed; onClosed cannot run without the loop.
          drainScheduled.set(false)
          closed = true
          releaseHandoff()

  /** Releases everything in the handoff queue. Any thread, only once `closed` is set. */
  private def releaseHandoff(): Unit =
    var item = handoff.poll()
    while item != null do
      item match
        case enc: Encoded =>
          unreserve(enc.size)
          drop(enc, "connection closed")
        case b: Barrier => b.promise.trySuccess(null)
      item = handoff.poll()

  /** Any thread */
  private def drop(enc: Encoded, reason: String): Unit =
    enc.release()
    countDrop(reason, enc.size)

  /** Any thread */
  private def countDrop(reason: String, size: Long = 0): Unit =
    dropCount.incrementAndGet()
    dropsSinceLog.incrementAndGet()
    val now = System.nanoTime()
    val last = lastDropLog.get()
    if now - last >= DropLogIntervalNanos && lastDropLog.compareAndSet(last, now) then
      val n = dropsSinceLog.getAndSet(0)
      val mib = 1024 * 1024
      report(s"QUIC connection ${remoteName}: dropped $n message(s) since last report (latest: $reason, " +
        s"$size bytes). Queued on this connection: ${queuedBytes.get() / mib} MiB handed off, ${pendingTotal / mib} MiB " +
        s"on streams, ceiling ${ceiling / mib} MiB. Host: ${pool.usedBytes / mib} of ${pool.capacity / mib} MiB")

  private def report(text: String): Unit =
    if peerClient then logger.debug(text) else logger.warn(text)

  private def remoteName: String =
    val ch = channel
    if ch == null then "(unattached)" else String.valueOf(ch.remoteSocketAddress())

  // ==============================================================================================================
  // Loop
  // ==============================================================================================================

  /** The handshake succeeded. Writes the pre-handshake queue in a following loop task, after Netty has fired the
    * datagram extension event. If this connection is already closed the channel is closed.
    */
  def attach(ch: QuicChannel): Unit =
    assert(loop.inEventLoop(), "attach must run on the connection's loop")
    if closed then
      ch.close()
    else
      channel = ch
      if ch.pipeline().context(pipelineHandler) == null then
        ch.pipeline().addLast(pipelineHandler)
      ch.closeFuture().addListener((_: ChannelFuture) => close())
      loop.execute(activateTask)

  def handshakeFailed(cause: Throwable): Unit =
    assert(loop.inEventLoop(), "handshakeFailed must run on the connection's loop")
    if !closed then
      logger.debug(s"QUIC handshake failed: $cause")
      close()

  /** Drops everything not yet written, completes all barriers, closes the channel and calls `onClosed` once */
  def close(): Unit =
    assert(loop.inEventLoop(), "close must run on the connection's loop")
    if !closed then
      closed = true
      releaseHandoff()
      var item = preHandshake.poll()
      while item != null do
        item match
          case enc: Encoded => drop(enc, "connection closed")
          case b: Barrier => b.promise.trySuccess(null)
        item = preHandshake.poll()
      preHandshakeBytes = 0
      waitingBarriers.forEach(_.trySuccess(null))
      waitingBarriers.clear()
      if keepaliveTask != null then
        keepaliveTask.cancel(false)
        keepaliveTask = null
      inFlight.clear() // Netty fails and releases these as the channels close
      if channel != null then
        channel.close()
        // Closing the QuicChannel normally closes its streams, failing and releasing their queued writes. But
        // QuicheQuicChannel.doClose allocates direct packet buffers before it reaches that step, and an exception
        // there (an OutOfMemoryError once direct memory is exhausted) skips it and is swallowed. Closing a stream
        // that is already closed does nothing.
        slots.foreach: s =>
          if s.stream != null then
            s.stream.close()
      try
        onClosed(this)
      catch
        case NonFatal(e) => logger.warn(s"QUIC onClosed callback failed: $e")

  private def activate(): Unit =
    if !closed && !active then
      active = true
      var item = preHandshake.poll()
      while item != null do
        process(item)
        item = preHandshake.poll()
      preHandshakeBytes = 0
      flushTouched()
      try
        onActive(this)
      catch
        case NonFatal(e) => logger.warn(s"QUIC onActive callback failed: $e")
      activated = true

  /** Sends a keepalive whenever nothing has been written for `idle`, until the connection closes.
    *
    * Netty QUIC 4.2.19 exposes no way to send a QUIC PING frame (`QuicChannel` has no ping or keep-alive method),
    * so the keepalive is a 1-byte datagram holding `KeepaliveByte` (0). DATAGRAM frames are ack-eliciting, so it
    * resets both sides' idle timers. Messages never travel as datagrams, so the receiver discards it silently
    * (`isKeepalive`), and logs any other datagram as unexpected. It is written directly rather than through `submit`: it is loop-side, carries no
    * payload, and must not count against or be dropped by the message budget.
    */
  def startKeepalive(idle: Duration): Unit =
    assert(loop.inEventLoop(), "startKeepalive must run on the connection's loop")
    if !closed && keepaliveNanos == 0 then
      keepaliveNanos = math.max(1L, idle.toNanos)
      scheduleKeepalive()

  private def scheduleKeepalive(): Unit =
    val delay = math.max(0L, lastWriteNanos + keepaliveNanos - System.nanoTime())
    try keepaliveTask = loop.schedule((() => keepaliveCheck()): Runnable, delay, TimeUnit.NANOSECONDS)
    catch case _: RejectedExecutionException => () // the loop is shutting down

  private def keepaliveCheck(): Unit =
    if !closed then
      if System.nanoTime() - lastWriteNanos >= keepaliveNanos then
        sendKeepalive()
      scheduleKeepalive()

  private def sendKeepalive(): Unit =
    val ch = channel
    if maxDatagramLength >= 1 && ch != null then
      val buf = ch.alloc().buffer(1).writeByte(KeepaliveByte)
      ch.writeAndFlush(buf) // Netty releases buf if the write fails
    // Counted even when not sent, so a peer without datagram support is not retried in a tight loop
    lastWriteNanos = System.nanoTime()

  private def drain(): Unit =
    drainCount.incrementAndGet()
    // Cleared before polling, so an item added after this point schedules another drain
    drainScheduled.set(false)
    if closed then
      releaseHandoff()
    else
      var n = 0L
      var item = handoff.poll()
      while item != null do
        n += 1
        item match
          case enc: Encoded => unreserve(enc.size)
          case _ => ()
        if active then
          process(item)
        else
          holdUntilAttached(item)
        item = handoff.poll()
      drainedCount += n
      flushTouched()

  private def holdUntilAttached(item: AnyRef): Unit = item match
    case enc: Encoded =>
      // Accepted while below its own bound, which takes nothing from the shared budget
      if preHandshakeBytes >= config.preHandshakeBytes then
        drop(enc, "pre-handshake budget exceeded")
      else
        preHandshakeBytes += charge(enc.size)
        preHandshake.add(enc)
    case b: Barrier => preHandshake.add(b)

  private def process(item: AnyRef): Unit = item match
    case b: Barrier => startBarrier(b.promise)
    case enc: Encoded =>
      try
        sendStream(enc)
      catch
        case NonFatal(e) =>
          // The conversions release what they own on failure; release() is a no-op once consumed
          drop(enc, s"write failed: $e")

  private def sendStream(enc: Encoded): Unit =
    // The per-stream high-water marks (pickStream) hold pending bytes to about the ceiling
    val slot =
      if pendingTotal >= floor && !pool.hasRoom then null
      else if enc.isSmall then pickSmall()
      else pickStream()
    if slot == null then
      drop(enc, "no writable stream or send budget exceeded")
    else
      val s = slot.stream
      val size = enc.size
      val frame = enc.toStreamFrame(s.alloc())
      val f = s.write(frame)
      lastWriteNanos = System.nanoTime()
      if !touchedStreams.contains(s) then
        touchedStreams.add(s)
      track(f, frame, slot, size)
      if slot.pending > maxPending then
        maxPending = slot.pending

  /** The small-message stream, or the pool when it is full */
  private def pickSmall(): Slot =
    val s = usable(smallSlot)
    if s != null && s.pending < streamHighWater then s else pickStream()

  /** The large-message pool, round-robin from `cursor`, skipping slots that are opening, closed or not writable.
    *
    * Writable means fewer than `streamHighWater` bytes are pending on the stream. Netty QUIC stream channels do not
    * use `WRITE_BUFFER_WATER_MARK`: their `isWritable` is quiche's stream capacity, which the congestion window
    * bounds, so it turns false after a few packets' worth of data on a fresh connection. The high-water mark is
    * therefore enforced here, from the bytes whose write futures have not completed. The check happens before the
    * write, so one message may overshoot it.
    */
  private def pickStream(): Slot =
    var i = 0
    var found: Slot = null
    while found == null && i < nStreams do
      val idx = (cursor + i) % nStreams
      val s = usable(idx)
      if s != null && s.pending < streamHighWater then
        found = s
        cursor = (idx + 1) % nStreams
      i += 1
    found

  /** The slot at `idx` if its stream is open, opening a new stream for an empty or closed slot */
  private def usable(idx: Int): Slot =
    var slot = slots(idx)
    if slot.stream != null && !slot.stream.isOpen then
      slot = new Slot(idx) // closed or reset: replace lazily
      slots(idx) = slot
    if slot.stream == null then
      if slot.opening == null then
        slot.opening = channel.createStream(QuicStreamType.UNIDIRECTIONAL, null)
      val f = slot.opening
      // Netty normally completes the open synchronously when called on the loop
      if f.isDone then
        slot.opening = null
        if f.isSuccess then
          val s = f.getNow
          // Set as specified, though Netty QUIC streams ignore it; see pickStream
          s.config().setOption(ChannelOption.WRITE_BUFFER_WATER_MARK, streamWaterMark)
          if streamAllocatorForTests != null then
            s.config().setAllocator(streamAllocatorForTests)
          slot.stream = s
    if slot.stream != null then slot else null

  private def track(f: ChannelFuture, frame: ByteBuf, slot: Slot, size: Long): Unit =
    slot.pending += size
    pendingTotal += size
    pool.add(size)
    delayReport.written(slot.index, slot.pending)
    if f.isDone then
      writeDone(f, frame, slot, size, 0)
    else
      val started = System.nanoTime()
      inFlight.add(f)
      f.addListener: (_: ChannelFuture) =>
        inFlight.remove(f)
        writeDone(f, frame, slot, size, System.nanoTime() - started)

  private def writeDone(f: ChannelFuture, frame: ByteBuf, slot: Slot, size: Long, delayNanos: Long): Unit =
    slot.pending -= size
    pendingTotal -= size
    pool.add(-size)
    delayReport.completed(slot.index, delayNanos, System.nanoTime())
      .foreach(text => report(s"QUIC connection $remoteName: $text"))
    if !f.isSuccess then
      // Netty releases the message of a failed write, except when its stream channel throws anything but an
      // UnsupportedOperationException while copying a frame with heap components to direct memory (e.g. an
      // OutOfMemoryError when direct memory is exhausted): the write fails and the frame is left to its caller.
      // Nothing else holds a failed frame, so whatever reference is left is ours to drop.
      if frame.refCnt() > 0 then
        frame.release()
      countDrop(s"write failed: ${f.cause()}")

  private def startBarrier(p: Promise[Void]): Unit =
    if inFlight.isEmpty then
      p.trySuccess(null)
    else
      val snapshot = inFlight.toArray(new Array[ChannelFuture](0))
      waitingBarriers.add(p)
      var remaining = snapshot.length
      val listener: ChannelFutureListener = _ =>
        remaining -= 1
        if remaining == 0 then
          waitingBarriers.remove(p)
          p.trySuccess(null)
      snapshot.foreach(_.addListener(listener))

  private def flushTouched(): Unit =
    if !touchedStreams.isEmpty then
      touchedStreams.forEach(_.flush())
      touchedStreams.clear()

object QuicConnection:
  private val DropLogIntervalNanos: Long = TimeUnit.SECONDS.toNanos(1)

  /** The single byte of a keepalive datagram. See `startKeepalive`. */
  val KeepaliveByte: Int = 0

  /** Whether a received datagram is a keepalive. Does not consume or release `buf`. */
  def isKeepalive(buf: io.netty.buffer.ByteBuf): Boolean =
    buf.readableBytes() == 1 && buf.getByte(buf.readerIndex()) == KeepaliveByte

  private final class Barrier(val promise: Promise[Void])

  /** One stream of the pool. Loop-owned. */
  private final class Slot(val index: Int):
    var opening: NFuture[QuicStreamChannel] = null
    var stream: QuicStreamChannel = null
    var pending: Long = 0
