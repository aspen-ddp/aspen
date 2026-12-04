package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{ObjectState, ReadError}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.aspen.common.store.StoreId

trait ObjectReader {
  val pointer: ObjectPointer
  val ida: IDA

  val allStores: Set[StoreId] = (0 until ida.width).map(i => StoreId(pointer.poolId, i.toByte)).toSet

  def receivedResponseFrom(storeId: StoreId): Boolean

  def noResponses: Set[StoreId]

  def result: Option[Either[ReadError, ObjectState]]

  def receiveReadResponse(response:ReadResponse): Option[Either[ReadError, ObjectState]]

  def numResponses: Int

  /** True when the last reply of a store other than `store` shows transaction `tx` applied: its object revision or
    * one of its keys' revisions. Stores apply only committed transactions */
  def appliedElsewhere(store: StoreId, tx: UUID): Boolean

  def receivedResponsesFromAllStores: Boolean = numResponses == ida.width

  def debugLogStatus(header: String, log: String => Unit): Unit
}

