package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer}

import scala.concurrent.{ExecutionContext, Future}

/** An ObjectReader that delegates to `client`, except that a full read of an object for which `intercept` returns
  * Some answers with that Future instead (a failure, or a stale state captured earlier). `intercept` is consulted
  * on every read, so it can count reads or answer only the first.
  */
class InterceptingReader(val client: AspenClient,
                         intercept: ObjectPointer => Option[Future[ObjectState]]) extends ObjectReader:

  private given ExecutionContext = ExecutionContext.parasitic

  def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] =
    intercept(pointer) match
      case Some(f) => f.map(_.asInstanceOf[DataObjectState])
      case None => client.read(pointer, comment)

  def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] =
    intercept(pointer) match
      case Some(f) => f.map(_.asInstanceOf[KeyValueObjectState])
      case None => client.read(pointer, comment)

  def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
    client.readKeys(pointer, keys, comment)

  def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                   comment: String): Future[KeyValueObjectState] =
    client.readKeyRange(pointer, startKey, endKey, ordering, comment)

  def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
    client.readMetadata(pointer, comment)

  def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int],
                comment: String): Future[DataObjectRangeState] =
    client.readRange(pointer, offset, length, comment)

  def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)],
                 comment: String): Future[List[DataObjectRangeState]] =
    client.readRanges(pointer, ranges, comment)

  def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite],
                           comment: String): Future[RangedWriteState] =
    client.readRangedWriteState(pointer, writes, comment)

  def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
    client.readAppendPosition(pointer, comment)
