package io.github.aspen_ddp.aspen.server.crl

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.server.DurableFiles

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import scala.concurrent.{Future, Promise}

object CrashRecoveryLog:
  /** Where a device's CRL files live */
  def deviceCrlDir(devicePath: os.Path): os.Path = devicePath / "crl"

  /** Where the CRL that replaces a lost device CRL is created before it is renamed to deviceCrlDir. Whatever an
   *  interrupted or failed creation left there is removed at device load and before each creation */
  def replacementCrlDir(devicePath: os.Path): os.Path = devicePath / "crl.creating"

  /** Creates a new device's crl directory and forces it to disk. Device creation must do this: a device that holds
   *  stores but has no crl directory is taken to have lost its CRL, and its stores are rebuilt. */
  def createDeviceCrlDir(devicePath: os.Path): Unit =
    os.makeDir.all(deviceCrlDir(devicePath))
    DurableFiles.syncDirectory(devicePath)

  /** Writes `state` (transactions and applied stubs) to `saveFilePath`, replacing it atomically and forcing it to disk
   *  before returning (DurableFiles): the file is what lets a closed store, possibly on a disk pulled right after its
   *  shutdown, resume its transactions wherever it is next loaded. */
  def saveStoreState(storeId: StoreId,
                     state: StoreRecoveryState,
                     saveFilePath: os.Path): Unit =
    DurableFiles.writeWith(saveFilePath): fos =>
      val header = new Array[Byte](17)

      val storeIdHeader = ByteBuffer.wrap(header)
      storeIdHeader.order(ByteOrder.BIG_ENDIAN)
      storeIdHeader.putLong(storeId.poolId.uuid.getMostSignificantBits)
      storeIdHeader.putLong(storeId.poolId.uuid.getLeastSignificantBits)
      storeIdHeader.put(storeId.poolIndex)

      fos.write(header)

      def write(entry: codec.StoreCRLEntry): Unit =
        val length = new Array[Byte](8)
        val msg = entry.toByteArray

        ByteBuffer.wrap(length).order(ByteOrder.BIG_ENDIAN).putLong(msg.size)

        fos.write(length)
        fos.write(msg)

      state.transactions.foreach(trs => write(codec.StoreCRLEntry(trs = Some(Codec.encode(trs)))))
      state.appliedStubs.foreach: (txid, start) =>
        val stub = codec.AppliedStub(Some(Codec.encodeUUID(txid.uuid)), start.asLong)
        write(codec.StoreCRLEntry(appliedStub = Some(stub)))

  /** Thrown by loadStoreState for a file that is shorter than its own framing says: a write
   *  that never finished, or a file truncated by a crash. */
  class TruncatedSaveFile(path: os.Path, what: String)
    extends Exception(s"CRL save file $path is truncated: $what")

  /** Reads a file written by saveStoreState. Strict: a file cut short anywhere -- including a
   *  zero-length one -- throws TruncatedSaveFile rather than loading as fewer transactions, so a
   *  caller deciding whether a store's state is intact can rely on it. */
  def loadStoreState(saveFilePath: os.Path): (StoreId, StoreRecoveryState) =
    var trsList: List[TransactionRecoveryState] = Nil
    var stubs: Map[TransactionId, HLCTimestamp] = Map()
    val fc = os.read.channel(saveFilePath)
    try
      def readFully(buf: ByteBuffer, what: String): Unit =
        while buf.hasRemaining do
          if fc.read(buf) < 0 then
            throw TruncatedSaveFile(saveFilePath, what)
        buf.position(0)

      val header = ByteBuffer.allocate(17)
      header.order(ByteOrder.BIG_ENDIAN)
      readFully(header, "header")
      val msb = header.getLong()
      val lsb = header.getLong()
      val idx = header.get()

      val storeId = StoreId(io.github.aspen_ddp.aspen.common.pool.PoolId(new UUID(msb, lsb)), idx)

      while fc.position() < fc.size() do
        val lbb = ByteBuffer.allocate(8)
        lbb.order(ByteOrder.BIG_ENDIAN)
        readFully(lbb, "entry length")
        val entryLength = lbb.getLong
        if entryLength < 0 || entryLength > fc.size() - fc.position() then
          throw TruncatedSaveFile(saveFilePath, s"entry of $entryLength bytes")

        val entryBytes = new Array[Byte](entryLength.toInt)
        readFully(ByteBuffer.wrap(entryBytes), "entry")

        val m = codec.StoreCRLEntry.parseFrom(entryBytes)
        (m.trs, m.appliedStub) match
          case (Some(trs), None) => trsList = Codec.decode(trs) :: trsList
          case (None, Some(codec.AppliedStub(Some(uuid), start, _))) =>
            stubs += (TransactionId(Codec.decodeUUID(uuid)) -> HLCTimestamp(start))
          case _ => throw InvalidSaveFile(saveFilePath, "an entry is neither a transaction nor an applied stub")

      (storeId, StoreRecoveryState(trsList.reverse, stubs))
    finally
      fc.close()

  /** Thrown, or carried by a failed load, when a store's CRL save file cannot be used. */
  class InvalidSaveFile(path: os.Path, reason: String)
    extends Exception(s"CRL save file $path is unusable: $reason")

  /** Whether `t`, thrown reading a save file, leaves its content unknown rather than shows it unusable: an I/O error
   *  or a VM error (EIO, EMFILE, ENOMEM, out of memory), which may clear on a later attempt. A missing file and bytes
   *  that do not parse are no read failure: they are what the file holds, on every attempt */
  def isUnreadable(t: Throwable): Boolean = t match
    case _: java.nio.file.NoSuchFileException | _: com.google.protobuf.InvalidProtocolBufferException => false
    case _: java.io.IOException | _: java.io.UncheckedIOException | _: VirtualMachineError => true
    case _ => false

  /** Loads the save file at `saveFilePath` as `storeId`'s state. Left for any file that is
   *  missing, truncated, unparsable, or whose header names a different store: in every such case
   *  the transactions it held are not recoverable from it. A file that could not be read (isUnreadable) says
   *  nothing of its content, so the error is thrown instead, for the caller to retry rather than take the state
   *  for lost (systemic-loss-protection D1-D4). */
  def loadValidStoreState(saveFilePath: os.Path,
                          storeId: StoreId): Either[InvalidSaveFile, StoreRecoveryState] =
    try
      val (fileStoreId, trs) = loadStoreState(saveFilePath)
      if fileStoreId == storeId then
        Right(trs)
      else
        Left(InvalidSaveFile(saveFilePath, s"it belongs to store $fileStoreId, not $storeId"))
    catch
      case t: Throwable if isUnreadable(t) => throw t
      case t: Throwable => Left(InvalidSaveFile(saveFilePath, t.toString))


trait CrashRecoveryLog {
  /** The transactions held for `storeId`. May block on the CRL's own thread: stores recover through readStoreState */
  def getFullRecoveryState(storeId: StoreId): List[TransactionRecoveryState]

  /** The applied stubs held for `storeId` (StoreRecoveryState). May block on the CRL's own thread, as
    * getFullRecoveryState does */
  def getAppliedStubs(storeId: StoreId): Map[TransactionId, HLCTimestamp]

  /** Everything held for `storeId`, its transactions and its applied stubs, which stay in the CRL: removed only by
    * deleteTransactions, which records the deletion. A transfer out writes them to its save file first, so a crash or
    * failed save in between leaves the CRL holding them. The default reads getFullRecoveryState and getAppliedStubs,
    * for CRLs whose reads do not block. */
  def readStoreState(storeId: StoreId): Future[StoreRecoveryState] =
    Future.successful(StoreRecoveryState(getFullRecoveryState(storeId), getAppliedStubs(storeId)))

  /** Saves `state`, read from a crl_save.log, as `storeId`'s: its transactions and its applied stubs */
  def loadStore(storeId: StoreId,
                state: StoreRecoveryState): Future[Unit] =

    import scala.concurrent.ExecutionContext.Implicits.global

    def saveT(trs: TransactionRecoveryState): Future[Unit] =
      val p = Promise[Unit]()
      def c(): Unit =
        p.success(())
      save(trs.txd.transactionId, trs, c)
      p.future

    def saveStub(txid: TransactionId, start: HLCTimestamp): Future[Unit] =
      val p = Promise[Unit]()
      saveAppliedStub(storeId, txid, start, () => p.success(()))
      p.future

    // Stubs first: a stub's save replaces a transaction's state of the same id, which a later save then keeps
    Future.sequence(state.appliedStubs.toList.map(saveStub)).flatMap: _ =>
      Future.sequence(state.transactions.map(saveT)).map(_ => ())

  /** Saves `state` for `txid`; `completionHandler` runs once it is durable, on the CRL's completion thread (SimpleCRL),
    * in the order the saves were made across entries (within one entry, newest first). A handler must not block: it delays every later one of the device */
  def save(txid: TransactionId, state: TransactionRecoveryState, completionHandler: () => Unit): Unit

  /** Forgets the object data of `txid`'s state, in memory only: nothing is written, so a restart may still recover
    * the data until the state is next saved or deleted. A store that needs the data durably gone saves the state
    * without it (Tx.persistWithoutUpdateOf; transaction-recovery 7.4) */
  def dropTransactionObjectData(storeId: StoreId, txid: TransactionId): Unit

  /** Runs `handler` once every request of `storeId`'s queued before this call is durable, on the CRL's completion thread. A
    * deletion has no completion of its own; this orders a later write elsewhere (a backend deletion) after it. The
    * default runs it at once, for CRLs that keep nothing on disk. A CRL that dies runs it never */
  def whenDurable(storeId: StoreId, handler: () => Unit): Unit = handler()

  /** Deletes the transaction state held for `txid` of `storeId`. An applied stub of it stays */
  def deleteTransaction(storeId: StoreId, txid: TransactionId): Unit

  /** Saves an applied stub for `txid` of `storeId`, in place of any transaction state the store holds for it, in one
    * write. `start` is the transaction's start timestamp, by which the store expires the stub. `completionHandler`
    * runs, on the CRL's completion thread, once it is durable. Never subject to CrlAdmission: a stub is a few dozen bytes, and
    * the stores that write one are concluding a transaction (StoreRecoveryState) */
  def saveAppliedStub(storeId: StoreId, txid: TransactionId, start: HLCTimestamp, completionHandler: () => Unit): Unit

  /** Deletes the applied stub held for `txid` of `storeId`, if any. Its transaction state, if any, stays */
  def deleteAppliedStub(storeId: StoreId, txid: TransactionId): Unit

  /** Deletes `txids` of `storeId`, transaction states and applied stubs alike, completing once the deletion is
    * durable: a restart does not recover them. An entry not held in memory is still deleted from the files. The
    * default only deletes them, for CRLs that keep nothing on disk. */
  def deleteTransactions(storeId: StoreId, txids: List[TransactionId]): Future[Unit] =
    txids.foreach: txid =>
      deleteTransaction(storeId, txid)
      deleteAppliedStub(storeId, txid)
    Future.unit

  /** Drops every entry of `storeId` for good, applied stubs included, completing once that is durable. For a store
    * whose state is discarded (it is rebuilt), or no longer on the device: the caller must already have made it
    * unservable (in `lost/`) or know it is not here. Only the entries held when it is called are dropped:
    * entries saved after the call, by the store loaded again (transferred back), are kept, however long the drop
    * takes. The default reads through readStoreState and then deletes, for CRLs that keep nothing on disk: a same-id
    * save between the two would be deleted. SimpleCRL drops in one request on its thread (crash-recovery-log C14). */
  def dropStore(storeId: StoreId): Future[Unit] =
    readStoreState(storeId).flatMap(state => deleteTransactions(storeId, state.entryIds))(
      using scala.concurrent.ExecutionContext.parasitic)

  /** The stores the CRL holds entries for, applied stubs included. The default holds none, for CRLs that keep nothing
    * on disk. */
  def storesWithEntries(): Future[Set[StoreId]] = Future.successful(Set())

  /** Stops the CRL's threads. Blocks until they have stopped. What was not yet written is discarded, as at a crash:
    * every Future it returned and had not answered, and every later one, fails with CrlClosed; handler-style
    * completions (save, saveAppliedStub, whenDurable) of discarded requests never run */
  def shutdown(): Unit = ()

  /** How many bytes of live state the CRL admits */
  def admissionLimitBytes: Long = Long.MaxValue

  /** The most admissionLimitBytes the CRL can ever reach, under any device config: a load is judged never to fit
    * against it, not against the limit now or at the configured growth cap (StoreLoader.neverFits). The default is
    * the limit now, for CRLs that do not grow */
  def maxAdmissionLimitBytes: Long = admissionLimitBytes

  /** The most CRL bytes, as CrlAdmission counts them, one transaction of one store may hold. A prepare past it is
    * dropped unsaved (Frontend.admitPrepare's Oversized), so no entry can outgrow a stream (crash-recovery-log
    * 10.20). The default is unlimited, for CRLs that keep nothing on disk */
  def maxTransactionBytes: Long = Long.MaxValue

  /** Asks the CRL for more room: SimpleCRL grows by one stream if its growth policy allows, one growth at a time and
    * no sooner than its back-off after a refused or failed one. Idempotent and cheap, callable from any thread: the
    * work runs on a thread of the CRL's own. The default does nothing, for CRLs that do not grow */
  def requestGrowth(): Unit = ()

  /** Registers `f`, called on the CRL's thread with the new admissionLimitBytes after each committed growth. The
    * default never calls it */
  def onAdmissionLimitRaised(f: Long => Unit): Unit = ()

  /** What the CRL held for each store when it was opened, as CrlAdmission counts it (`CrlAdmission.recoveredBytes`).
    * The device's admission is charged for all of it at open, retained for each store until the store loads (and
    * counts its own afresh) or its entries leave the CRL: the records of stores that do not load are copied forward
    * like any other (crash-recovery-log 6, admission). The default holds none, for CRLs that keep nothing on disk. */
  def recoveredBytesByStore: Map[StoreId, Long] = Map()

  /** Completes, with the cause, if the CRL fails: its thread or its writer died. Nothing is written from then on, and
    * every Future it returned or returns fails with CrlFailed. The default never completes */
  def failed: Future[Throwable] = Future.never
}
