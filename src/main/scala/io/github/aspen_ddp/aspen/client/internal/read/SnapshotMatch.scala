package io.github.aspen_ddp.aspen.client.internal.read

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectState}

/** Whether a snapshot read's settled validation of an object shows the state its candidate was read at.
  *
  * Revision and refcount always: every DataUpdate requires and moves the revision, every refcount change advances
  * its update serial, and revisions never repeat. A KeyValue object also compares each key it read by presence,
  * revision and timestamp: a blind key Insert moves no object revision, and a TKVL move keeps a key's revision at a
  * new timestamp. Its min/max/left/right need no comparison: changing them requires and moves the revision.
  */
object SnapshotMatch:

  def matches(candidate: ObjectState, validation: ObjectState): Boolean =
    val sameObject = candidate.revision == validation.revision && candidate.refcount == validation.refcount
    (candidate, validation) match
      case (c: KeyValueObjectState, v: KeyValueObjectState) => sameObject && keyVersions(c) == keyVersions(v)
      case (_: KeyValueObjectState, _) | (_, _: KeyValueObjectState) =>
        throw new IllegalStateException(s"A KeyValue state is compared with another kind: $candidate, $validation")
      case _ => sameObject

  private def keyVersions(s: KeyValueObjectState) = s.contents.view.mapValues(v => (v.revision, v.timestamp)).toMap
