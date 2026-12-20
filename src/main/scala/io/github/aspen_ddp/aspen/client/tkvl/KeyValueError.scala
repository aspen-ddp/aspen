package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.AspenError
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectPointer, ObjectRevision}

sealed abstract class KeyValueError(cause: Throwable = null) extends AspenError(cause = cause)

class BelowMinimumError(minimum: Key, attempted: Key) extends KeyValueError

class OutOfRange extends KeyValueError

class CorruptedLinkedList extends KeyValueError

/** Thrown when a single split is insufficient to insert all requested content */
class NodeSizeExceeded extends KeyValueError

/** A TKVL tier is configured with a `maxNodeSize` larger than its allocator can hold. `limit` is the largest
  * node size allowed for `tier` (see `NodeAllocator.nodeSizeLimit`). Raised rather than clamping the node size.
  */
final case class NodeSizeExceedsAllocatorLimit(tier: Int, requested: Int, limit: Int) extends KeyValueError:
  override def getMessage: String =
    s"TKVL tier $tier has maxNodeSize $requested, above its allocator's limit of $limit bytes"

class KeyDoesNotExist(val key: Key) extends KeyValueError

/** A batch delete of `key` at `revision` (`TieredKeyValueList.prepareUpdates`) found the node read not holding the key
  * at that revision: a concurrent write changed or removed it. The transaction is aborted; a retry reads afresh.
  */
final case class KeyNotAtRevision(key: Key, revision: ObjectRevision) extends KeyValueError:
  override def getMessage: String = s"TKVL key is not held at revision $revision"

/** A batch requiring `key` to be absent (`TieredKeyValueList.prepareUpdates`' `requireAbsent`) found the node read
  * holding it. The transaction is aborted; a retry reads afresh.
  */
final case class KeyNotAbsent(key: Key) extends KeyValueError:
  override def getMessage: String = "TKVL key required to be absent is present"

/** `cause` carries the underlying decode failure when the root could not be read out of an
  * inode. Without it the original traceback is lost entirely. */
class InvalidRoot(cause: Throwable = null) extends KeyValueError(cause)

class TierAlreadyCreated extends KeyValueError

class InvalidConfiguration extends KeyValueError

class EmptyTree extends KeyValueError

class BrokenTree extends KeyValueError

/** The tree's node encoding cannot enforce the requested insert requirement (see `NodeEncoding.insert`). DataObject
  * trees support only "key must not exist".
  */
class UnsupportedRequirement(val kind: TreeKind) extends KeyValueError:
  override def getMessage: String = s"Revision requirements are not supported by $kind trees"

/** A batch on an empty tree needs to require, writing nothing, that the tree stays empty
  * (`RootManager.prepareRequireEmpty`), which root managers of type `typeId` cannot express. The batch fails, staging
  * nothing, rather than leave the requirement unchecked.
  */
final case class RequireEmptyUnsupported(typeId: RootManagerTypeId) extends KeyValueError:
  override def getMessage: String =
    s"Root manager type ${typeId.uuid} cannot require a TKVL tree to stay empty"

/** A DataObject-tree update would modify `pointer`, a node the same transaction already modifies. DataObject nodes
  * are rewritten whole, so one transaction can change a node only once.
  */
final case class NodeAlreadyModified(pointer: ObjectPointer) extends KeyValueError:
  override def getMessage: String = s"TKVL node ${pointer.id} is already modified in this transaction"

/** `createInitialNode` read the tree fresh and found that it has a root node: another transaction created it since
  * the tree was read empty. The transaction is aborted, staging nothing; a retry reads afresh and finds the node.
  */
final class InitialNodeAlreadyExists extends KeyValueError:
  override def getMessage: String = "Initial TKVL node already exists."

/** A tree was opened through the facade for `expected` trees, but its root is of kind `actual` */
final case class WrongTreeKind(expected: TreeKind, actual: TreeKind) extends KeyValueError:
  override def getMessage: String = s"Expected a $expected tree but the root is a $actual tree"

/** A tree update would modify the object hosting the tree's root, `pointer`, which the same transaction already
  * modifies, as when two updates of one transaction both create the initial node of an empty tree
  */
final case class RootAlreadyModified(pointer: ObjectPointer) extends KeyValueError:
  override def getMessage: String = s"TKVL root object ${pointer.id} is already modified in this transaction"

/** A root update (`RootManager.prepareRootUpdate`) found the stored root, `found`, other than the one its caller
  * decided from, `expected`: another root change committed in between. The transaction is aborted with nothing
  * staged; a retry reads the root afresh and decides again.
  */
final case class RootChanged(expected: RootId, found: RootId) extends KeyValueError:
  override def getMessage: String = s"TKVL root changed from $expected to $found before its update"

/** The object hosting the tree's root, `pointer`, is proven deleted, so the tree is gone: it reads as empty, and a
  * write to it (a root update, the initial node, a requirement that it stays empty) fails with this, aborting the
  * transaction. Object ids are never reused, so the tree cannot come back.
  */
final case class TreeHostDeleted(pointer: ObjectPointer) extends KeyValueError:
  override def getMessage: String = s"The object hosting the TKVL root, ${pointer.id}, is deleted"
