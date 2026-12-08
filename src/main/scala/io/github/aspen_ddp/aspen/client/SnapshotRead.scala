package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer}

/** One object of a snapshot read (AspenClient.readSnapshot) and how to read it. `S` is the state it returns */
sealed abstract class SnapshotRead[S <: ObjectState]:
  def pointer: ObjectPointer

object SnapshotRead:
  /** A DataObject's full content */
  final case class Data(pointer: DataObjectPointer) extends SnapshotRead[DataObjectState]

  /** A KeyValue object's full content */
  final case class KeyValue(pointer: KeyValueObjectPointer) extends SnapshotRead[KeyValueObjectState]

  /** The given keys of a KeyValue object (as ObjectReader.readKeys) */
  final case class Keys(pointer: KeyValueObjectPointer, keys: List[Key]) extends SnapshotRead[KeyValueObjectState]

  /** The keys of a KeyValue object within a range (as ObjectReader.readKeyRange) */
  final case class KeyRange(pointer: KeyValueObjectPointer, start: Key, end: Key, ordering: KeyOrdering)
    extends SnapshotRead[KeyValueObjectState]

  /** Any object's metadata: revision, refcount and timestamp */
  final case class Metadata(pointer: ObjectPointer) extends SnapshotRead[MetadataObjectState]

/** The result of a snapshot read: every requested object's state at one moment.
  *
  * @param states the states in request order
  * @param passes the read passes it took: 2 when no object changed while it ran, 0 for an empty request
  */
final class SnapshotResult(val states: Vector[ObjectState], val passes: Int, requests: Vector[SnapshotRead[?]]):

  /** The state `request` returned. NoSuchElementException for a request that was not part of the read */
  def apply[S <: ObjectState](request: SnapshotRead[S]): S =
    val i = requests.indexOf(request)
    if i < 0 then
      throw new NoSuchElementException(s"$request was not part of the snapshot read")
    else
      states(i).asInstanceOf[S]
