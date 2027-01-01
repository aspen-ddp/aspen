package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.network.TxStatusResponse.TxStatus
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDisposition, TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.server.FileStat
import io.github.aspen_ddp.aspen.server.crl.{CrashRecoveryLog, StoreRecoveryState, TransactionRecoveryState}
import io.github.aspen_ddp.aspen.server.rebuild.RebuildDisk
import io.github.aspen_ddp.aspen.server.store.backend.Backend
import io.github.aspen_ddp.aspen.server.transaction.TransactionStatusCache

/** What an Arrived copy's files say of the transactions its store took part in: what the store, loaded from the copy,
 *  would report to expiry's status queries (Frontend.receiveStatusRequestWithoutTx, Tx.statusForExpiry).
 *  ArrivedCopyStateSuite compares the two; a change to either belongs in both */
final case class ArrivedCopyState(saved: StoreRecoveryState, acceptorSince: Option[HLCTimestamp]):
  private lazy val held: Map[TransactionId, TransactionRecoveryState] =
    saved.transactions.map(trs => trs.txd.transactionId -> trs).toMap

  /** The status to reply for a transaction started at `start`; None is "unknown": not held, and never to be joined.
   *  `cached` is the host's status cache entry for it. True only of a transaction so old that no later load of the store
   *  could join it or change what it holds of it (ArrivedStores decides that).
   *
   *  An applied stub counts as nothing held: a loaded store drops one of that age (Frontend.expireStubs) */
  def answer(txid: TransactionId, start: HLCTimestamp,
             cached: Option[TransactionStatusCache.Entry]): Option[TxStatus] =
    val amnesiac = acceptorSince.exists(start < _)
    held.get(txid) match
      case Some(trs) =>
        Some(TxStatus(trs.status, finalized = false, late = false, holdsAcceptorState = true,
          acceptedAbort = trs.paxosAcceptorState.accepted.isDefined,
          votedCommit = trs.disposition == TransactionDisposition.VoteCommit))
      case None =>
        cached.filter(_.status != TransactionStatus.Unresolved) match
          case Some(e) => Some(TxStatus(e.status, e.finalized, e.late, holdsAcceptorState = amnesiac, amnesiac = amnesiac))
          case None if amnesiac =>
            Some(TxStatus(TransactionStatus.Unresolved, finalized = false, late = false, holdsAcceptorState = true,
              amnesiac = true))
          case None => None

object ArrivedCopyState:
  /** Runs on the device's lane. Throws where a file's presence or content cannot be known, or the save file is not
   *  valid: the copy then says nothing */
  def read(storePath: os.Path, storeId: StoreId): ArrivedCopyState =
    val saveFile = Backend.crlSaveFile(storePath)
    val saved =
      if FileStat.exists(saveFile) then CrashRecoveryLog.loadValidStoreState(saveFile, storeId).fold(throw _, identity)
      else StoreRecoveryState.Empty
    ArrivedCopyState(saved, RebuildDisk.readAcceptorSince(storePath))
