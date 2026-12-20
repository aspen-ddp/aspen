package io.github.aspen_ddp.aspen.common.paxos

/** Learns whether abort was chosen: abort is the only value ever accepted (paxos-transactions 7.2) */
class Learner( val numPeers: Int, val quorumSize: Int ):

  require(quorumSize >= numPeers/2 + 1)

  private var highestProposalId: Option[ProposalId] = None
  private val peersAccepted = new java.util.BitSet(numPeers)
  private var chosen = false

  /** A quorum accepted abort at one proposal id */
  def abortChosen: Boolean = chosen
  def peerBitset: java.util.BitSet = peersAccepted.clone().asInstanceOf[java.util.BitSet]

  /** Returns abortChosen after counting `m` */
  def receiveAccepted(m: Accepted): Boolean =
    if chosen then
      if m.proposalId >= highestProposalId.get then
        // If a peer gained permission to send an Accept message for a proposal id higher than the
        // one we saw achieve resolution, the peer must have learned of the consensual value. We can
        // therefore update our peer map to show that this peer has correctly accepted the final value
        peersAccepted.set(m.fromPeer)
      true
    else
      if highestProposalId.isEmpty then
        highestProposalId = Some(m.proposalId)

      if m.proposalId > highestProposalId.get then
        peersAccepted.clear()
        highestProposalId = Some(m.proposalId)

      if m.proposalId == highestProposalId.get then
        peersAccepted.set(m.fromPeer)

      if peersAccepted.cardinality() >= quorumSize then
        chosen = true

      chosen
