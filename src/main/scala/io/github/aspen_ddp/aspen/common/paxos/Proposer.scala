package io.github.aspen_ddp.aspen.common.paxos

/** Proposes abort, the only value Paxos ever chooses: a commit is decided by the votes, never by an Accept
  * (paxos-transactions 7.2). An Accept goes out once a prepare quorum is reached and either the local proposal is
  * set (an abort-certain tally) or a promise of the quorum reports an accepted abort, which a proposer may always
  * re-propose
  */
class Proposer(
                val peerId: Byte,
                val numPeers: Int,
                val quorumSize: Int):

  require(quorumSize >= numPeers/2 + 1)

  private var localProposal = false
  private var proposalId = ProposalId.initialProposal(peerId)
  private var highestProposalId = proposalId
  private var acceptedAbortReported = false

  private val promisesReceived = new java.util.BitSet(numPeers)

  def prepareQuorumReached: Boolean = promisesReceived.cardinality() >= quorumSize

  def haveLocalProposal: Boolean = localProposal

  def numPromises: Int = promisesReceived.cardinality()

  def maySendAccept: Boolean = prepareQuorumReached && (acceptedAbortReported || localProposal)

  /** Sets the local proposal: abort. Cannot be undone */
  def proposeAbort(): Unit = localProposal = true

  /** Used to reduce the chance of receiving Nacks to our Prepare messages */
  def updateHighestProposalId(pid: ProposalId): Unit = if pid > highestProposalId then highestProposalId = pid

  /** Abandons the current Paxos round and prepares for the next.
    *
    * After calling this method the current Prepare message will contain a ProposalID higher than any previously
    * seen and all internal state tracking will be reset to represent the new round. A reported accepted abort is
    * kept: it was really accepted, and abort stays the only value
    */
  def nextRound(): Unit =
    proposalId = ProposalId(highestProposalId.number+1, peerId)
    highestProposalId = proposalId
    promisesReceived.clear()

  def currentProposalId: ProposalId = proposalId

  /** An Accept (of abort) once maySendAccept holds */
  def currentAcceptMessage(): Option[Accept] = Option.when(maySendAccept)(Accept(proposalId))

  def receivePromise(promise: Promise): Unit =
    updateHighestProposalId(promise.proposalId)

    if promise.proposalId == proposalId then
      promisesReceived.set(promise.fromPeer)
      if promise.lastAccepted.isDefined then acceptedAbortReported = true
