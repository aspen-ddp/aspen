package io.github.aspen_ddp.aspen.common.paxos

/** @param accepted the proposal id at which abort was accepted: abort is the only value ever accepted */
case class PersistentState(
                            promised: Option[ProposalId],
                            accepted: Option[ProposalId])

object PersistentState {
  def initial: PersistentState = PersistentState(None, None)
}
