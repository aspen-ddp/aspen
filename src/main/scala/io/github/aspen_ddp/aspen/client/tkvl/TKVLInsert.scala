package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}

/** One insert of a batch update (`TieredKeyValueList.prepareUpdates`, `DataObjectTKVL.prepareUpdates`).
  *
  * By default the insert is checked (`PutRequirement.Checked`): a competing write of `key` aborts the transaction.
  *
  * With `requireDoesNotExist`, the transaction fails with `KeyAlreadyExists` if the tree already holds `key`. That
  * makes the common allocate-an-object-and-store-its-pointer pattern safe to retry: a retry of a transaction that did
  * commit fails instead of storing a second pointer.
  *
  * With `requiredRevision`, the key must be held at that revision (`PutRequirement.AtRevision`, KeyValue-object trees
  * only).
  *
  * With `replaces`, the insert is conditional and checked: given the value the node read holds for `key`, the
  * function returns the value written in its place (`value` or any other, the held one included: writing it again
  * moves the key's revision), or `None` to drop the insert from the batch: no write and no requirement. An absent
  * key is always inserted with `value`. Either way a competing write of the key aborts the transaction, and the
  * retry reads and decides again, so writers that all use the same function never move the value backward
  * (`MissedUpdateMarker`). It takes none of the other options.
  */
final case class TKVLInsert(key: Key,
                            value: Value,
                            requireDoesNotExist: Boolean = false,
                            requiredRevision: Option[ObjectRevision] = None,
                            replaces: Option[Value => Option[Value]] = None):
  require(List(requireDoesNotExist, requiredRevision.isDefined, replaces.isDefined).count(identity) <= 1,
    "A TKVLInsert takes at most one of requireDoesNotExist, requiredRevision and replaces")

  def requirement: PutRequirement =
    if requireDoesNotExist then PutRequirement.MustNotExist
    else requiredRevision.fold(PutRequirement.Checked)(PutRequirement.AtRevision(_))
