package io.github.aspen_ddp.aspen.common

import io.github.aspen_ddp.aspen.common.ida.IDA

/** Global hard caps on object and transaction sizes. Every layer that sizes or checks them uses these values.
  * Both caps come from the current implementation (chiefly the CRL, whose stream floor `CrlSizingDefaults.MinStreamBytes`
  * is derived from `MaxStoreTransactionBytes`), not from the system's design, and could be raised in the future
  */
object SizeLimits:
  /** The largest object any pool may hold: 8 MiB */
  val MaxObjectBytes: Int = 8 << 20

  /** The slice limit that holds exactly `MaxObjectBytes` under `ida`, or `declared` when that is smaller. Stores
    * (`StoreConfig.effectiveMaxSliceSize`) and pools (`StoragePoolState.effectiveMaxSliceSize`) both compute their
    * limit with this, so they always agree
    */
  def clampSliceSize(ida: IDA, declared: Option[Int]): Int =
    val capSlice = ida.minSliceSizeFor(MaxObjectBytes).toInt
    declared.fold(capSlice)(math.min(_, capSlice))

  /** The most CRL bytes, as `storeTransactionBytes` counts them, one store's transaction may hold: 32 MiB */
  val MaxStoreTransactionBytes: Long = 32L << 20

  /** SimpleCRL's static record of a saved transaction (LogContent.staticDataSize): TxId 33, txd location 14,
    * disposition 1, Paxos state 11, object-update count 4. Rewritten with each save; the latest is the live one
    */
  val TxOverheadBytes: Long = 63

  /** Per object update in that record: object UUID 16 + data location 14 */
  val ObjectUpdateOverheadBytes: Long = 30

  /** What an object update's data costs the CRL */
  def objectUpdateBytes(dataSize: Long): Long = dataSize + ObjectUpdateOverheadBytes

  /** What one store's transaction is counted for in the CRL: its record, serialized description and object data */
  def storeTransactionBytes(serializedTxdSize: Long, updateDataSizes: Iterator[Long]): Long =
    TxOverheadBytes + serializedTxdSize + updateDataSizes.map(objectUpdateBytes).sum
