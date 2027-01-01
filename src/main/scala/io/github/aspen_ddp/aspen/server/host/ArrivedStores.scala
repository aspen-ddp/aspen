package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.network.{ArrivedStoreStatusRequest, StoreArrived, TxStatusRequest, TxStatusResponse}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.Host
import io.github.aspen_ddp.aspen.server.store.Frontend
import scribe.Logging

import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, TimeoutException}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

object ArrivedStores:
  /** How often a host announces the arrived copies it holds */
  val AnnouncePeriod: FiniteDuration = 5.seconds

  /** How long after a host last announced a store queries are sent to it */
  val HintLifetime: FiniteDuration = 30.seconds

  /** How old a transaction must be for an answer: past the freeze of a store that holds it (Tx.frozen), which comes after
   *  the forget floor of one that does not, by `margin`, which is more than hosts' clocks differ */
  def answerLimit(horizon: FiniteDuration, heartbeatPeriod: Duration, margin: FiniteDuration): FiniteDuration =
    def finite(d: Duration): FiniteDuration = FiniteDuration(d.toMillis, MILLISECONDS)
    horizon + Frontend.expiryMargin(finite(Host.txHeartbeatTimeout(heartbeatPeriod)), finite(heartbeatPeriod)) + margin

  /** How long a check of the transfer may take before it counts as failed */
  val CheckLimit: FiniteDuration = 10.seconds

  /** A copy that arrived on this host. `state` is None until its files are read, and for good if they cannot be */
  private final class Arrival(val sds: LocalStorageDeviceState, val fromDeviceId: StorageDeviceId,
                              val transferId: Option[UUID]):
    var state: Option[ArrivedCopyState] = None
    /** The queries waiting for the next check of the transfer, and whether one is running */
    var waiting: List[TxStatusRequest] = Nil
    var checking: Boolean = false

/** Answers expiry's status queries (TxStatusRequest) for stores whose copy has arrived on this host and is not served
 *  yet, and sends the queries of this host's stores to the hosts that hold such copies.
 *
 *  A store in transfer is silent, and expiry holds an undecided transaction while a store is silent. The metadata update
 *  that ends a transfer of a bootstrap-pool store is such a transaction itself, so without these answers a split vote on
 *  it would never end. The copy only reports what its store took part in: it never votes, accepts, applies or serves.
 *
 *  An answer must stay true whatever becomes of the transfer (docs/safety/paxos-transactions.md 10.10, "An arrived
 *  store's answer"). So a query is answered only if its transaction is older than `answerLimit`, and if a read begun
 *  after that was checked finds the transfer still under way in the tree: then no other copy had been served until the
 *  transaction was past the floor and the freeze of every load to come, on any host's clock.
 *
 *  Runs on the control thread, except `ask` and `heard` */
class ArrivedStores(ctx: DeviceControl, answerMargin: FiniteDuration) extends Logging:
  import ctx.given
  import ArrivedStores.*

  /** Written on the control thread, read by `ask` on any */
  private val arrivals = new ConcurrentHashMap[StoreId, Arrival]()

  /** The other hosts' announcements: each store's hosts, and when each was last heard, in wallClockMillis. More than one
   *  while a host has not heard that its transfer was aborted: only the one of the current transfer answers */
  private val hints = new ConcurrentHashMap[StoreId, Map[HostId, Long]]()

  private[server] val answerLimit: FiniteDuration =
    ArrivedStores.answerLimit(ctx.transactionHorizon, ctx.heartbeatPeriod, answerMargin)

  /** `storeId`'s copy on `sds` is Arrived, for transfer `transferId` from `fromDeviceId`: announces it, and reads what it
   *  can say. Called again for the same transfer when an earlier update of its metadata is resumed */
  def arrived(storeId: StoreId, sds: LocalStorageDeviceState, fromDeviceId: StorageDeviceId,
              transferId: Option[UUID]): Unit =
    val arrival = new Arrival(sds, fromDeviceId, transferId)
    ctx.copyRegistry.pathOf(sds, storeId).foreach: path =>
      arrivals.put(storeId, arrival)
      announce(storeId)
      ctx.onControl("copy arrived state", sds.io.submit(JobKind.LoadInputs, Some(storeId))(
        TransferDisk.readArrivedCopy(path, storeId))):
        case Success(state) => arrival.state = Some(state)
        case Failure(t) =>
          logger.warn(s"Not answering for store $storeId until it is served: the files of its arrived copy on device " +
                      s"${sds.storageDeviceId} could not be read: $t")

  /** Whether the copy's files are read: tests */
  private[server] def ready(storeId: StoreId): Boolean = Option(arrivals.get(storeId)).exists(_.state.isDefined)

  private def announce(storeId: StoreId): Unit =
    ctx.net.broadcastGossip(StoreArrived(storeId, ctx.hostId, HLCTimestamp.now))

  /** Announces each copy still Arrived, and forgets the others. Every AnnouncePeriod */
  def announce(): Unit =
    arrivals.forEach: (storeId, arrival) =>
      if isArrived(storeId, arrival) then announce(storeId) else arrivals.remove(storeId, arrival)
    val now = ctx.wallClockMillis()
    hints.replaceAll((_, hosts) => hosts.filter((_, at) => isFresh(at, now)))
    hints.values.removeIf(_.isEmpty)

  /** The device is still the loaded one, and its copy still this transfer's and Arrived */
  private def isArrived(storeId: StoreId, arrival: Arrival): Boolean =
    ctx.devices.isLoaded(arrival.sds) && !ctx.router.loaded.contains(storeId) &&
      ctx.copyRegistry.copiesOf(arrival.sds).flatMap(_.copies.get(storeId)).exists: record =>
        record.phase match
          case Phase.Arrived(id) => arrival.transferId.exists(_.toString == id)
          case _ => false

  private def isFresh(at: Long, now: Long): Boolean = now - at <= HintLifetime.toMillis

  /** Another host's announcement. Any thread */
  def heard(m: StoreArrived): Unit =
    hints.merge(m.storeId, Map(m.hostId -> ctx.wallClockMillis()), _ ++ _): Unit

  /** Called for each query a store of this host sends: if the store asked has a copy arrived here, or on hosts that
   *  announced one, those are asked as well. Any thread */
  def ask(request: TxStatusRequest): Unit =
    if arrivals.containsKey(request.to) then
      // Gossip is not delivered to its sender, so this host knows of its own arrivals only from here
      ctx.threading.controlEvents.execute(() => answer(request))
    val now = ctx.wallClockMillis()
    hints.getOrDefault(request.to, Map()).foreach: (hostId, at) =>
      if isFresh(at, now) then
        ctx.client.sendBestEffortHostMessage(ArrivedStoreStatusRequest(hostId, ctx.client.clientId, request))

  /** Replies to `request` if its store's copy is Arrived here and the reply can never become false. Silent otherwise, as
   *  a store in transfer is: the asker asks again */
  def answer(request: TxStatusRequest): Unit =
    Option(arrivals.get(request.to)).foreach: arrival =>
      val age = ctx.wallClockMillis() - request.startTimestamp.wallTime
      if arrival.state.isDefined && age > answerLimit.toMillis && isArrived(request.to, arrival) then
        // Waits for a check begun from now on: one already running may have read the tree too early for this transaction
        arrival.waiting ::= request
        if !arrival.checking then
          check(request.to, arrival)

  /** Checks that the transfer still stands, and then answers the queries that waited for it. Plain reads: a settled one
   *  (AspenClient.settledReader) waits for undecided transactions, which are what these answers are to end */
  private def check(storeId: StoreId, arrival: Arrival): Unit =
    val queries = arrival.waiting
    arrival.waiting = Nil
    arrival.checking = true
    val reads =
      try
        val pool = ctx.client.getStoragePoolState(storeId.poolId)
        val source = ctx.metadata.readTransferSourceState(arrival.fromDeviceId)
        pool.flatMap(p => source.map((p, _)))
      catch case NonFatal(t) => Future.failed(t)
    // A read has no time limit of its own, and one that never ended would keep the copy silent for good
    val checked = Promise[(StoragePoolState, StorageDeviceState)]()
    val timer = ctx.scheduler.schedule(CheckLimit):
      checked.tryFailure(new TimeoutException(s"no answer within $CheckLimit")): Unit
    reads.onComplete(checked.tryComplete)
    checked.future.onComplete: result =>
      timer.cancel()
      arrival.checking = false
      result match
        case Success((pool, source)) =>
          val stands = pool.stores(storeId.poolIndex).storageDeviceId == arrival.fromDeviceId &&
            source.stores.get(storeId).exists: entry =>
              entry.status == StorageDeviceState.StoreStatus.TransferringOut &&
                entry.transferDevice.contains(arrival.sds.storageDeviceId) &&
                arrival.transferId.isDefined && entry.transferId == arrival.transferId
          if stands && isArrived(storeId, arrival) then
            arrival.state.foreach(state => queries.foreach(reply(state, _)))
        case Failure(t) =>
          logger.warn(s"Not answering ${queries.size} status queries for the arrived store $storeId: its transfer could " +
                      s"not be checked: $t")
      if arrival.waiting.nonEmpty then
        check(storeId, arrival)

  private def reply(state: ArrivedCopyState, q: TxStatusRequest): Unit =
    val status = state.answer(q.transactionId, q.startTimestamp, ctx.txStatusCache.getStatus(q.transactionId))
    logger.info(s"Answering for the arrived store ${q.to} about transaction ${q.transactionId}: " +
                status.fold("unknown")(_.toString))
    ctx.net.sendTransactionMessage(TxStatusResponse(q.from, q.to, q.transactionId, q.requestUUID, status))
