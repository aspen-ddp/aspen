package io.github.aspen_ddp.aspen.common.network

import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId}

import java.util.UUID
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, ObjectType, ReadError, ReadType}
import io.github.aspen_ddp.aspen.common.paxos.ProposalId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.{ObjectUpdate, TransactionDescription, TransactionDisposition, TransactionId, TransactionStatus}

sealed abstract class Message

case class HostHeartbeat(hostId: HostId) extends Message

/** Gossip: the hosts' own announcements, and the messages clients send each other (`ClientGossip`). Carried as the
  * scalecube gossip payload between hosts. Hosts forward it to the clients subscribed to them (see `GossipSubscribe`)
  * as a direct message. A client may receive the same message from each of its relay hosts, so applying one must be
  * idempotent.
  */
sealed abstract class Gossip extends Message

/** `storeId` is now hosted, and served, by `hostId`. `timestamp` is that of the StoragePoolState config value naming
  * the new host, so receivers can ignore a message older than the mapping they already hold. `onlineTimestamp` is
  * when the store came online there, which clears any older StoreOffline (see `StoreAvailabilityTracker`). A
  * rebuilt store, or one whose transfer was abandoned, comes back online under an unchanged mapping, so the two
  * timestamps are compared separately.
  */
final case class StoreMoved(storeId: StoreId,
                            hostId: HostId,
                            timestamp: HLCTimestamp,
                            onlineTimestamp: HLCTimestamp) extends Gossip

/** `storeId` went offline at `timestamp` for a transfer out or a rebuild. A later StoreMoved brings it back. */
final case class StoreOffline(storeId: StoreId, timestamp: HLCTimestamp) extends Gossip

/** `hostId` holds a complete copy of `storeId`, arrived by a transfer whose metadata update has not committed: the pool
  * still names the source, which has closed its copy, and nothing serves the store. The host answers expiry's status
  * queries for it (ArrivedStoreStatusRequest). Sent repeatedly while that lasts, and only to hosts
  */
final case class StoreArrived(storeId: StoreId, hostId: HostId, timestamp: HLCTimestamp) extends Gossip

/** `hostId`'s new endpoint. `timestamp` is that of the HostState value holding it, so receivers can ignore a message
  * older than the entry they already hold.
  */
final case class HostEndpointChanged(hostId: HostId,
                                     address: String,
                                     dataPort: Int,
                                     httpPort: Int,
                                     storeTransferPort: Int,
                                     timestamp: HLCTimestamp) extends Gossip

/** An application's message from one client to all others (`AspenClient.sendGossip`). Sent by a client to its relay
  * hosts, it is a submission, which each of them spreads to the other hosts; sent by a host to a client, it is
  * forwarded gossip. The sender's relays spread it independently, so receivers drop repeats by `messageId`.
  */
final case class ClientGossip(messageId: UUID, messageType: UUID, data: Array[Byte]) extends Gossip:
  override def equals(other: Any): Boolean = other match
    case o: ClientGossip =>
      messageId == o.messageId && messageType == o.messageType && java.util.Arrays.equals(data, o.data)
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(messageId, messageType, java.util.Arrays.hashCode(data))

object ClientGossip:
  /** The most `data` a message may carry, in bytes. Every message goes to every host and every client. */
  val MaxDataSize: Int = 8 * 1024

/** An application's message from one client directly to another that listens (`AspenClient.sendClientMessage`).
  * `toClient` is the client it is meant for: another process that has taken over the address drops it.
  */
final case class ClientMessage(toClient: ClientId, messageType: UUID, data: Array[Byte]) extends Message:
  override def equals(other: Any): Boolean = other match
    case o: ClientMessage =>
      toClient == o.toClient && messageType == o.messageType && java.util.Arrays.equals(data, o.data)
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(toClient.uuid, messageType, java.util.Arrays.hashCode(data))

object ClientMessage:
  /** The most `data` a message may carry, in bytes */
  val MaxDataSize: Int = 8 * 1024

/** Asks a host for the endpoint it holds for `hostId`. Answered over the connection it arrived on. */
final case class HostEndpointQuery(hostId: HostId) extends Message

/** None: the answering host holds no resolved, timestamped entry for `hostId` */
final case class HostEndpointAnswer(hostId: HostId, endpoint: Option[HostEndpointChanged]) extends Message

/** The receiving host is `actualHostId`, not `intendedHostId`; the message was dropped */
final case class WrongHost(intendedHostId: HostId, actualHostId: HostId) extends Message

/** Sent by a client to each of its gossip relay hosts, starting or renewing a lease under which that host forwards
  * it every gossip message and host online/offline change it sees. Handled by QuicNet itself.
  */
final case class GossipSubscribe(fromClient: ClientId) extends Message

/** Host liveness forwarded by a relay host to its gossip subscribers: hosts that came online and hosts that went
  * offline. The snapshot sent when a subscription starts lists every host the relay sees online, and none offline,
  * plus the relay's store availability (`stores`); changes after that carry no `stores`, since store availability
  * travels as gossip. Handled by QuicNet itself.
  *
  * `snapshot` is true only for the subscription snapshot, which lets a client know it holds the relay's complete view.
  */
final case class HostOnlineStatus(online: List[HostId],
                                  offline: List[HostId],
                                  stores: Map[StoreId, StoreAvailability] = Map(),
                                  snapshot: Boolean = false) extends Message

/** Carries an opaque scalecube transport payload between hosts. Handled by QuicNet itself; it is not a
  * HostMessage and never reaches the MessageHandler.
  */
final case class ClusterTransportMessage(
                                          fromHost: HostId,
                                          fromBootId: UUID,
                                          toHost: HostId,
                                          payload: Array[Byte]
                                        ) extends Message:
  override def equals(other: Any): Boolean = other match
    case o: ClusterTransportMessage =>
      fromHost == o.fromHost && fromBootId == o.fromBootId && toHost == o.toHost &&
        java.util.Arrays.equals(payload, o.payload)
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(fromHost, fromBootId, toHost, java.util.Arrays.hashCode(payload))

sealed abstract class ClientRequest extends Message {
  val toStore: StoreId
  val fromClient: ClientId
}

sealed abstract class ClientResponse extends Message {
  val toClient: ClientId
  val fromStore: StoreId
}

sealed abstract class HostMessage extends Message:
  val toHost: HostId
  val fromClient: ClientId

sealed abstract class HostResponse extends Message:
  val toClient: ClientId
  val fromHost: HostId

final case class StartStoreTransfer(
                                     toHost: HostId,
                                     fromClient: ClientId,
                                     fromDevice: StorageDeviceId,
                                     storeId: StoreId,
                                     timestamp: HLCTimestamp,
                                     transferUUID: UUID
                                   ) extends HostMessage

final case class CheckStorageDevice(
                                     toHost: HostId,
                                     fromClient: ClientId,
                                     deviceId: StorageDeviceId
                                   ) extends HostMessage

final case class ServiceMessage(
                                 toHost: HostId,
                                 fromClient: ClientId,
                                 serviceUUID: UUID,
                                 encodedContent: Array[Byte]
                               ) extends HostMessage:
  override def equals(other: Any): Boolean = other match
    case o: ServiceMessage =>
      toHost == o.toHost && fromClient == o.fromClient && serviceUUID == o.serviceUUID &&
        java.util.Arrays.equals(encodedContent, o.encodedContent)
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(toHost, fromClient, serviceUUID, java.util.Arrays.hashCode(encodedContent))

final case class ExecuteSystemTask(
                                    toHost: HostId,
                                    fromClient: ClientId,
                                    taskId: UUID,
                                    taskStatePointer: KeyValueObjectPointer
                                  ) extends HostMessage

/** A message for a system task (`AspenClient.sendSystemTaskMessage`), sent by the SystemTaskExecutorService to the host it
  * assigned the task to. That host drops it if it does not run the task.
  */
final case class DeliverSystemTaskMessage(
                                           toHost: HostId,
                                           fromClient: ClientId,
                                           taskId: UUID,
                                           content: Array[Byte]
                                         ) extends HostMessage:
  override def equals(other: Any): Boolean = other match
    case o: DeliverSystemTaskMessage =>
      toHost == o.toHost && fromClient == o.fromClient && taskId == o.taskId &&
        java.util.Arrays.equals(content, o.content)
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(toHost, fromClient, taskId, java.util.Arrays.hashCode(content))


/** Asks `toHost` whether it has completed a repair sweep of `storeId`. It answers with a StoreSweptReply */
final case class StoreSweptQuery(
                                  toHost: HostId,
                                  fromClient: ClientId,
                                  queryId: UUID,
                                  storeId: StoreId
                                ) extends HostMessage

/** `request`, also sent to its store as usual, for the host that announced the store's arrival (StoreArrived). If that
  * host can answer, it does so with an ordinary TxStatusResponse from the store; otherwise it says nothing
  */
final case class ArrivedStoreStatusRequest(
                                            toHost: HostId,
                                            fromClient: ClientId,
                                            request: TxStatusRequest
                                          ) extends HostMessage

final case class StoreSweptReply(
                                  toClient: ClientId,
                                  fromHost: HostId,
                                  queryId: UUID,
                                  storeId: StoreId,
                                  swept: Boolean
                                ) extends HostResponse

sealed abstract class TxMessage extends Message {
  val to: StoreId
  val from: StoreId
  val transactionId: TransactionId
}

final case class Read(
                       toStore: StoreId,
                       fromClient: ClientId,
                       readUUID: UUID,
                       objectPointer: ObjectPointer,
                       readType: ReadType,
                       awaitCommit: Set[TransactionId] = Set()) extends ClientRequest:
  override def toString: String = f"Read toStore $toStore from $fromClient uuid $readUUID object ${objectPointer.id}"

final case class ReadResponse( toClient: ClientId,
                               fromStore: StoreId,
                               readUUID: UUID,
                               readTime: HLCTimestamp,
                               result: Either[ReadError.Value, ReadResponse.CurrentState]) extends ClientResponse:
  override def toString: String = f"ReadResponse toClient $toClient from $fromStore uuid $readUUID"

object ReadResponse {
  case class CurrentState(
                           revision: ObjectRevision,
                           refcount: ObjectRefcount,
                           timestamp: HLCTimestamp,
                           sizeOnStore: Int,
                           objectData: Option[DataBuffer],
                           lockedWriteTransactions: Set[TransactionId],
                           lockedKeys: Set[Key] = Set(),
                           objectLocked: Boolean = false) {

    override def equals(other: Any): Boolean = other match {
      case rhs: CurrentState =>

        val dmatch = (objectData, rhs.objectData) match {
          case (Some(lhs), Some(r)) => lhs.compareTo(r) == 0
          case (None, None) => true
          case _ => false
        }

        revision == rhs.revision && refcount == rhs.refcount && dmatch && lockedWriteTransactions == rhs.lockedWriteTransactions &&
          lockedKeys == rhs.lockedKeys && objectLocked == rhs.objectLocked

      case _ => false
    }

    /** Excludes timestamp and sizeOnStore, matching equals */
    override def hashCode: Int = (revision, refcount, objectData, lockedWriteTransactions, lockedKeys, objectLocked).##
  }
}

final case class TransactionCompletionQuery(
                                             toStore: StoreId,
                                             fromClient: ClientId,
                                             queryUUID: UUID,
                                             transactionId: TransactionId) extends ClientRequest:
  override def toString: String = f"TransactionCompletionQuery to $toStore from $fromClient query $queryUUID tx $transactionId"

final case class TransactionCompletionResponse(
                                                toClient: ClientId,
                                                fromStore: StoreId,
                                                queryUUID: UUID,
                                                isComplete: Boolean) extends ClientResponse:
  override def toString: String = f"TransactionCompletionResponse to $toClient from $fromStore query $queryUUID isComplete $isComplete"

/** Asks a store for the allocations in its pool that it holds unfinalized (rebuild-process.md, pending allocations),
  * and the transactions whose commit vote it may still cast or hold unresolved (HeldVote). A store still loading its
  * CRL does not answer */
final case class CurrentAllocationsRequest(toStore: StoreId,
                                           fromClient: ClientId,
                                           queryUUID: UUID) extends ClientRequest:
  override def toString: String = s"CurrentAllocationsRequest to $toStore from $fromClient query $queryUUID"

/** A transaction a store holds unfinalized that allocates `pointers` in the store's pool. `committed` is false while
  * the store knows no resolution */
final case class PendingAllocation(transactionId: TransactionId,
                                   committed: Boolean,
                                   pointers: List[ObjectPointer])

/** A transaction a store holds with its outcome unknown and a vote that is commit or not yet decided, a commit vote
  * that may still count (`committed` false), or one it knows committed and has not seen finalized (`committed` true).
  * `objectIds` are the transaction's objects in the store's pool (a rebuilt store's inherited votes and inherited
  * growth: Frontend.inheritedVotes, Frontend.inheritedGrowthLocks) */
final case class HeldVote(transactionId: TransactionId,
                          startTimestamp: HLCTimestamp,
                          objectIds: Set[ObjectId],
                          committed: Boolean = false)

final case class CurrentAllocationsReply(toClient: ClientId,
                                         fromStore: StoreId,
                                         queryUUID: UUID,
                                         allocations: List[PendingAllocation],
                                         heldVotes: List[HeldVote] = Nil) extends ClientResponse:
  override def toString: String =
    s"CurrentAllocationsReply to $toClient from $fromStore query $queryUUID: ${allocations.size} transactions"

/** Asks a store to withhold its vote on new writers of `objectId` so a repair proof can commit (repair-process 8.4).
  * Writers in `exempt` (the proof's own transaction) and ones already holding votes are not held. The hold ends on
  * `ReleaseWriteHold` or after `limitMillis` */
final case class OpenWriteHold(toStore: StoreId,
                               fromClient: ClientId,
                               holdId: UUID,
                               objectId: ObjectId,
                               exempt: Set[TransactionId],
                               limitMillis: Long) extends ClientRequest:
  override def toString: String = s"OpenWriteHold to $toStore from $fromClient hold $holdId object $objectId"

/** A store's answer to `OpenWriteHold`: the transactions on the object it has in flight (repair-process 8.4) */
final case class WriteHoldOpened(toClient: ClientId,
                                 fromStore: StoreId,
                                 holdId: UUID,
                                 inFlight: Set[TransactionId]) extends ClientResponse:
  override def toString: String = s"WriteHoldOpened to $toClient from $fromStore hold $holdId: ${inFlight.size} in flight"

/** Tells a store which held writers may now vote (repair-process 8.4) */
final case class AdmitWrites(toStore: StoreId,
                             fromClient: ClientId,
                             holdId: UUID,
                             admitted: Set[TransactionId]) extends ClientRequest:
  override def toString: String = s"AdmitWrites to $toStore from $fromClient hold $holdId: ${admitted.size} admitted"

/** A store's answer to `AdmitWrites` once the admitted writers have drained (repair-process 8.4) */
final case class WritesDrained(toClient: ClientId,
                               fromStore: StoreId,
                               holdId: UUID) extends ClientResponse:
  override def toString: String = s"WritesDrained to $toClient from $fromStore hold $holdId"

/** Ends a write hold (repair-process 8.4) */
final case class ReleaseWriteHold(toStore: StoreId,
                                  fromClient: ClientId,
                                  holdId: UUID) extends ClientRequest:
  override def toString: String = s"ReleaseWriteHold to $toStore from $fromClient hold $holdId"

final case class TransactionResolved(
                                      toClient: ClientId,
                                      fromStore: StoreId,
                                      transactionId: TransactionId,
                                      committed: Boolean) extends ClientResponse:
  override def toString: String = f"TransactionResolved to $toClient from $fromStore tx $transactionId committed $committed"

final case class TransactionFinalized(
                                       toClient: ClientId,
                                       fromStore: StoreId,
                                       transactionId: TransactionId,
                                       committed: Boolean) extends ClientResponse:
  override def toString: String = f"TransactionFinalized to $toClient from $fromStore tx $transactionId committed $committed"

final case class TransactionVote(
                                  toClient: ClientId,
                                  fromStore: StoreId,
                                  transactionId: TransactionId,
                                  disposition: TransactionDisposition.Value,
                                  /** An abort vote whose requirements failed only against committed state
                                    * (RequirementError.stale): the client's retry need not back off */
                                  stale: Boolean = false) extends ClientResponse:
  override def toString: String =
    f"TransactionVote to $toClient from $fromStore tx $transactionId disposition $disposition stale $stale"

/**
 * Sent in response to a transaction message if the recipient does not host the
 * store. Usually this will be due to the store having been transferred to a new
 * machine and the TransactionDriver is using the old, cached value.
 *
 * Note that the from: StoreId is the store not found
 */
final case class TxUnknownStore(
                                 to: StoreId,
                                 from: StoreId,
                                 transactionId: TransactionId,
                               ) extends TxMessage:

  override def toString: String = f"TxUnkonwnStore to $to from $from tx $transactionId"

final case class TxPrepare(
                            to: StoreId,
                            from: StoreId,
                            txd: TransactionDescription,
                            proposalId: ProposalId,
                            objectUpdates: List[ObjectUpdate],
                            // True for the originating client's prepares. The client sends them on
                            // the designated leader's behalf, so `from` names the leader either way.
                            fromClient: Boolean) extends TxMessage:

  override val transactionId: TransactionId = txd.transactionId

  override def toString: String = f"TxPrepare to $to from $from tx $transactionId proposalId $proposalId fromClient $fromClient"


final case class TxPrepareResponse(
                                    to: StoreId,
                                    from: StoreId,
                                    transactionId: TransactionId,
                                    response: Either[TxPrepareResponse.Nack, TxPrepareResponse.Promise],
                                    proposalId: ProposalId,
                                    disposition: TransactionDisposition.Value,
                                    collisions: List[TransactionId],
                                    /** The replying store's incarnation (Frontend.incarnation) */
                                    incarnation: Option[StoreIncarnation] = None) extends TxMessage:
  override def toString: String = f"TxPrepareResponse to $to from $from tx $transactionId proposalId $proposalId disposition $disposition response $response"

object TxPrepareResponse {
  case class Nack(promisedId: ProposalId)
  /** @param lastAccepted the id at which the store accepted abort, the only value ever accepted */
  case class Promise(lastAccepted: Option[ProposalId])
}

final case class TxAccept(
                           to: StoreId,
                           from: StoreId,
                           transactionId: TransactionId,
                           proposalId: ProposalId) extends TxMessage:
  override def toString: String = f"TxAccept (abort) to $to from $from tx $transactionId proposalId $proposalId"

final case class TxAcceptResponse(
                                   to: StoreId,
                                   from: StoreId,
                                   transactionId: TransactionId,
                                   proposalId: ProposalId,
                                   response: Either[TxAcceptResponse.Nack, TxAcceptResponse.Accepted.type]) extends TxMessage:
  override def toString: String = f"TxAcceptResponse to $to from $from tx $transactionId proposalId $proposalId response $response"

object TxAcceptResponse {
  case class Nack(promisedId: ProposalId)
  /** Accepted abort */
  case object Accepted
}

final case class TxResolved(
                             to: StoreId,
                             from: StoreId,
                             transactionId: TransactionId,
                             committed: Boolean,
                             late: Boolean,
                             proof: Boolean) extends TxMessage:
  override def toString: String =
    f"TxResolved to $to from $from tx $transactionId committed $committed late $late proof $proof"

final case class TxCommitted(
                              to: StoreId,
                              from: StoreId,
                              transactionId: TransactionId,
                              // List of object UUIDs that could not be committed due to transaction requirement errors
                              objectCommitErrors: List[ObjectId],
                              // The store keeps the transaction's CRL state past TxFinalized for a reload to replay (a
                              // failed backend commit), so the finalizer gives it an UnackedCommits entry
                              keptForReplay: Boolean) extends TxMessage:
  override def toString: String =
    f"TxCommitted to $to from $from tx $transactionId errors $objectCommitErrors kept for replay $keptForReplay"

final case class TxFinalized(
                              to: StoreId,
                              from: StoreId,
                              transactionId: TransactionId,
                              committed: Boolean,
                              late: Boolean,
                              // Stores for which the finalizer wrote UnackedCommits entries. Empty for aborts and late commits
                              owed: Set[StoreId],
                              // The transaction's start: a store with no Tx stamps the applied stub it writes with it
                              startTimestamp: HLCTimestamp) extends TxMessage:
  override def toString: String = f"TxFinalized to $to from $from tx $transactionId committed $committed late $late owed $owed"

final case class TxHeartbeat(
                              to: StoreId,
                              from: StoreId,
                              transactionId: TransactionId,
                              // The sending driver resolved the transaction committed and is running its finalization
                              // actions, none of which has failed: past expiry no other store needs to finalize it
                              finalizing: Boolean) extends TxMessage:
  override def toString: String = f"TxHeartbeat to $to from $from tx $transactionId finalizing $finalizing"

final case class TxStatusRequest(
                                  to: StoreId,
                                  from: StoreId,
                                  transactionId: TransactionId,
                                  requestUUID: UUID,
                                  startTimestamp: HLCTimestamp) extends TxMessage:
  override def toString: String = f"TxStatusRequest to $to from $from tx $transactionId request $requestUUID"

final case class TxStatusResponse(
                                   to: StoreId,
                                   from: StoreId,
                                   transactionId: TransactionId,
                                   requestUUID: UUID,
                                   status: Option[TxStatusResponse.TxStatus]) extends TxMessage:
  override def toString: String = f"TxStatusResponse to $to from $from tx $transactionId request $requestUUID status $status"

object TxStatusResponse {
  /** `holdsAcceptorState`: the replying store has a Tx for the transaction that takes part in Paxos (not muted), or
    * may have held acceptor state for it that it lost undecided (a rebuilt store, for a transaction started before its
    * acceptorSince). False makes the reply a non-holder's (ExpiryTally).
    * A response with no status means: not held, not remembered, and below the store's forget floor, so it can never
    * join the transaction
    */
  /** `acceptedAbort`: the replying Tx accepted abort, the only value ever accepted (paxos-transactions 7.2).
    * `votedCommit`: the replying Tx holds a durable commit vote (Tx.statusForExpiry), so it keeps T's update for its
    * objects and its locks across a crash, and applies it on a commit.
    * `amnesiac`: the replying store was rebuilt after T started (Frontend.mayHaveForgottenUndecided): it holds no
    * acceptor state, but its old incarnation may have. An unresolved Tx replies only once it is past expiry by its own
    * clock, when it promises and accepts nothing more (Tx.frozen), so the state it reports is final (ExpiryTally)
    */
  case class TxStatus(status: TransactionStatus.Value, finalized: Boolean, late: Boolean, holdsAcceptorState: Boolean,
                      acceptedAbort: Boolean = false, votedCommit: Boolean = false, amnesiac: Boolean = false)
}

