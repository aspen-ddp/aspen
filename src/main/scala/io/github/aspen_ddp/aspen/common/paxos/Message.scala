package io.github.aspen_ddp.aspen.common.paxos

/** Paxos messages. The only value ever proposed is abort: a commit is decided by the votes, never by an Accept
  * (paxos-transactions 7.2), so an Accept, an Accepted and an acceptor's accepted state carry no value */
sealed abstract class Message

case class Prepare(proposalId: ProposalId) extends Message

case class Nack(fromPeer:Byte,
                proposalId: ProposalId,
                promisedProposalId: ProposalId) extends Message

/** @param lastAccepted the proposal id at which the acceptor last accepted abort */
case class Promise(fromPeer: Byte,
                   proposalId: ProposalId,
                   lastAccepted: Option[ProposalId]) extends Message

/** Accept abort at `proposalId` */
case class Accept(proposalId: ProposalId) extends Message

/** Accepted abort at `proposalId` */
case class Accepted(fromPeer: Byte,
                    proposalId: ProposalId) extends Message
