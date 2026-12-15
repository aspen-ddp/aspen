package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.*

import scala.concurrent.{ExecutionContext, Future}


trait ObjectAllocator:

  val client: AspenClient

  val allocatorId: ObjectAllocatorId

  /** Largest object, in bytes, that this allocator can place. Pool and group allocators always return `Some`, at most
    * `SizeLimits.MaxObjectBytes` (8 MiB); `None` is left for other allocators with no limit of their own, which the
    * global cap still bounds. For a pool allocator it is
    * the pool's `maxObjectSize` (its effective `maxSliceSize`, which includes the backend's limit, converted through
    * the pool's IDA). For an allocation group it is the group's `maxObjectSize`, derived the same way from the
    * group's fixed `maxSliceSize` and IDA; every pool below the group accepts objects of that size.
    */
  def maxObjectSize: Option[Int]

  protected[client] def createDataObjectPointer()(using t: Transaction): Future[DataObjectPointer]

  protected[client] def createKeyValueObjectPointer()(using t: Transaction): Future[KeyValueObjectPointer]

  def allocateDataObject()(using t: Transaction): Future[DataObjectPointer] =
    given ExecutionContext = client.clientContext
    createDataObjectPointer().map: ptr =>
      t.addAllocatingObject(ptr)
      ptr

  def allocateKeyValueObject()(using t: Transaction): Future[KeyValueObjectPointer] =
    given ExecutionContext = client.clientContext
    createKeyValueObjectPointer().map: ptr =>
      t.addAllocatingObject(ptr)
      ptr

  def allocateDataObject(initialContent: DataBuffer,
                         initialRefcount: ObjectRefcount = ObjectRefcount(0,1))(using t: Transaction): Future[DataObjectPointer] =
    given ExecutionContext = client.clientContext
    createDataObjectPointer().map: ptr =>
      stageDataObjectAllocation(ptr, initialContent, initialRefcount)
      ptr

  /** Adds the allocation of `ptr`, a pointer from `createDataObjectPointer`, with its initial content to the
    * transaction. Creating the pointer stages nothing, so together they let a caller size the content by the new
    * object's pointer before adding anything to the transaction.
    */
  protected[client] def stageDataObjectAllocation(ptr: DataObjectPointer,
                                                  initialContent: DataBuffer,
                                                  initialRefcount: ObjectRefcount = ObjectRefcount(0,1))
                                                 (using t: Transaction): Unit =
    t.addAllocatingObject(ptr)
    t.overwrite(ptr, ObjectRevision.Allocating, initialContent)
    t.setRefcount(ptr, ObjectRefcount.Allocating, initialRefcount)

  def allocateKeyValueObject(initialContent: Map[Key,Value],
                             minimum: Option[Key] = None,
                             maximum: Option[Key] = None,
                             left: Option[Value] = None,
                             right: Option[Value] = None,
                             initialRefcount: ObjectRefcount = ObjectRefcount(0,1),
                             carried: Map[Key, ObjectRevision] = Map())(using t: Transaction): Future[KeyValueObjectPointer] =
    given ExecutionContext = client.clientContext
    createKeyValueObjectPointer().map: ptr =>
      stageKeyValueObjectAllocation(ptr, initialContent, minimum, maximum, left, right, initialRefcount, carried)
      ptr

  /** As `stageDataObjectAllocation`, for a pointer from `createKeyValueObjectPointer`. A key of `initialContent` in
    * `carried` is inserted with that revision (a carried `Insert`): the transaction must prove it with a
    * `KeyRevision` of the key at that revision on another object, as a TKVL move's lock on its source does.
    */
  protected[client] def stageKeyValueObjectAllocation(ptr: KeyValueObjectPointer,
                                                      initialContent: Map[Key,Value],
                                                      minimum: Option[Key] = None,
                                                      maximum: Option[Key] = None,
                                                      left: Option[Value] = None,
                                                      right: Option[Value] = None,
                                                      initialRefcount: ObjectRefcount = ObjectRefcount(0,1),
                                                      carried: Map[Key, ObjectRevision] = Map())
                                                     (using t: Transaction): Unit =
    t.addAllocatingObject(ptr)

    var ops: List[KeyValueOperation] = initialContent.map((k, v) => Insert(k, v.bytes, carried.get(k))).toList

    minimum.foreach: min =>
      ops = SetMin(min) :: ops
    maximum.foreach: max =>
      ops = SetMax(max) :: ops
    left.foreach: left =>
      ops = SetLeft(left.bytes) :: ops
    right.foreach: right =>
      ops = SetRight(right.bytes) :: ops

    t.update(ptr, None, None, Nil, ops)
    t.setRefcount(ptr, ObjectRefcount.Allocating, initialRefcount)

