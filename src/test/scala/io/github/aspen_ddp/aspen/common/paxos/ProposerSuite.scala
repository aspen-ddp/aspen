package io.github.aspen_ddp.aspen.common.paxos

import org.scalatest._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The Proposer proposes only abort: a commit is decided by the votes, never by an Accept (paxos-transactions 7.2) */
class ProposerSuite extends AnyFunSuite with Matchers:
  test("Update Proposal ID"):
    val p = new Proposer(0, 3, 2)

    p.currentProposalId should be (ProposalId.initialProposal(0))

    p.updateHighestProposalId(ProposalId(4,1))

    p.nextRound()

    p.currentProposalId should be (ProposalId(5,0))

  test("Prepare quorum ignores duplicate promises"):
    val p = new Proposer(0, 3, 2)

    p.prepareQuorumReached should be (false)
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.prepareQuorumReached should be (false)
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.prepareQuorumReached should be (false)
    p.receivePromise(Promise(1, ProposalId(1,0), None))
    p.prepareQuorumReached should be (true)

  test("Next round discards previous state"):
    val p = new Proposer(0, 3, 2)
    p.proposeAbort()
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.receivePromise(Promise(1, ProposalId(1,0), None))
    p.prepareQuorumReached should be (true)
    p.currentAcceptMessage() should be (Some(Accept(ProposalId(1,0))))

    p.nextRound()
    p.prepareQuorumReached should be (false)
    p.currentAcceptMessage() should be (None)

  test("Leadership acquisition before the local abort proposal"):
    val p = new Proposer(0, 3, 2)

    p.currentAcceptMessage() should be (None)
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.receivePromise(Promise(1, ProposalId(1,0), None))
    p.currentAcceptMessage() should be (None)
    p.maySendAccept should be (false)
    p.proposeAbort()
    p.maySendAccept should be (true)
    p.currentAcceptMessage() should be (Some(Accept(ProposalId(1,0))))

  test("Leadership acquisition after the local abort proposal"):
    val p = new Proposer(0, 3, 2)
    p.proposeAbort()
    p.haveLocalProposal should be (true)
    p.currentAcceptMessage() should be (None)
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.currentAcceptMessage() should be (None)
    p.receivePromise(Promise(1, ProposalId(1,0), None))
    p.currentAcceptMessage() should be (Some(Accept(ProposalId(1,0))))

  test("A quorum reporting an accepted abort re-proposes it without a local proposal"):
    val p = new Proposer(0, 3, 2)
    p.nextRound()
    p.currentProposalId should be (ProposalId(2,0))

    p.receivePromise(Promise(0, ProposalId(2,0), None))
    p.currentAcceptMessage() should be (None)
    p.receivePromise(Promise(1, ProposalId(2,0), Some(ProposalId(1,1))))
    p.haveLocalProposal should be (false)
    p.currentAcceptMessage() should be (Some(Accept(ProposalId(2,0))))

  test("A quorum with no accepted abort and no local proposal proposes nothing"):
    val p = new Proposer(0, 3, 2)
    p.receivePromise(Promise(0, ProposalId(1,0), None))
    p.receivePromise(Promise(1, ProposalId(1,0), None))
    p.maySendAccept should be (false)
    p.currentAcceptMessage() should be (None)
