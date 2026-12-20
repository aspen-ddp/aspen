package io.github.aspen_ddp.aspen.bench

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.crl.{CrashRecoveryLog, StoreRecoveryState, TransactionRecoveryState}
import io.github.aspen_ddp.aspen.server.crl.simple.SimpleCRL

import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}

/** A benchmark's CRLs on disk: one SimpleCRL per store, each in its own directory under `root`, as stores on separate
  * hosts each write their own device's CRL (DSYNC). For TestNetwork.HostOptions.crl, which hands one CRL to every store
  * the bootstrap host loads: this routes each call by store. Created fresh: `root` must not hold an earlier run's CRLs
  */
final class PerStoreDiskCrl(root: os.Path, numStreams: Int = 4, streamBytes: Long = 64L * 1024 * 1024)
  extends CrashRecoveryLog:

  private val crls = TrieMap[StoreId, SimpleCRL]()

  private def of(storeId: StoreId): SimpleCRL =
    crls.getOrElseUpdate(storeId, synchronized:
      crls.getOrElse(storeId, {
        val dir = root / s"${storeId.poolId.uuid}-${storeId.poolIndex}"
        os.makeDir.all(dir)
        SimpleCRL(dir, numStreams, streamBytes).crl
      }))

  def getFullRecoveryState(storeId: StoreId): List[TransactionRecoveryState] = of(storeId).getFullRecoveryState(storeId)

  def getAppliedStubs(storeId: StoreId): Map[TransactionId, HLCTimestamp] = of(storeId).getAppliedStubs(storeId)

  override def readStoreState(storeId: StoreId): Future[StoreRecoveryState] = of(storeId).readStoreState(storeId)

  def save(txid: TransactionId, state: TransactionRecoveryState, completionHandler: () => Unit): Unit =
    of(state.storeId).save(txid, state, completionHandler)

  def dropTransactionObjectData(storeId: StoreId, txid: TransactionId): Unit =
    of(storeId).dropTransactionObjectData(storeId, txid)

  override def whenDurable(storeId: StoreId, handler: () => Unit): Unit = of(storeId).whenDurable(storeId, handler)

  def deleteTransaction(storeId: StoreId, txid: TransactionId): Unit = of(storeId).deleteTransaction(storeId, txid)

  def saveAppliedStub(storeId: StoreId, txid: TransactionId, start: HLCTimestamp, completionHandler: () => Unit): Unit =
    of(storeId).saveAppliedStub(storeId, txid, start, completionHandler)

  def deleteAppliedStub(storeId: StoreId, txid: TransactionId): Unit = of(storeId).deleteAppliedStub(storeId, txid)

  override def deleteTransactions(storeId: StoreId, txids: List[TransactionId]): Future[Unit] =
    of(storeId).deleteTransactions(storeId, txids)

  override def dropStore(storeId: StoreId): Future[Unit] = of(storeId).dropStore(storeId)

  override def storesWithEntries(): Future[Set[StoreId]] =
    given ExecutionContext = ExecutionContext.parasitic
    Future.sequence(crls.values.toList.map(_.storesWithEntries())).map(_.flatten.toSet)

  override def shutdown(): Unit = crls.values.foreach(_.shutdown())
