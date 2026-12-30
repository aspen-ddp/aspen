package io.github.aspen_ddp.aspen.client.registries

import io.github.aspen_ddp.aspen.client.{AspenClient, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, KeyValueObjectPointer, Value}

import scala.concurrent.{ExecutionContext, Future}

object Registry:
  class DuplicateRegistration(val key: Key, val existing: Value)
    extends Exception(s"Duplicate registration for key $key")

  /** The key is registered to a value other than the one it was to be removed with */
  class OtherRegistration(val key: Key, val existing: Value)
    extends Exception(s"Key $key holds another registration")

class Registry(val client: AspenClient,
               containingObjectPtr: KeyValueObjectPointer,
               treeRootKey: Key):

  given ExecutionContext = client.clientContext

  private val tkvl = TieredKeyValueList(client, KVObjectRootManager(client, treeRootKey, containingObjectPtr))

  /** The same tree read with settled reads (AspenClient.settledReader), which reflect every transaction committed
    * before they began */
  private lazy val settledTkvl = TieredKeyValueList(client,
    KVObjectRootManager(client, treeRootKey, containingObjectPtr, readWith = Some(client.settledReader)))

  /** Fails with NoSuchElementException if no entry holds the key. A miss is confirmed with a settled read: an ordinary
    * read can miss a registration that committed but that no store has applied yet, from the commit voters' replies
    * (client/internal/CLAUDE.md, Settled reads), such as a name just registered by another process that learned the
    * commit from the votes and exited before the leader resolved it. A found entry costs nothing more
    */
  def get(key: Key): Future[Value] =
    tkvl.get(key).flatMap:
      case Some(vs) => Future.successful(vs.value)
      case None => settledTkvl.get(key).map:
        case None => throw new NoSuchElementException(key.toString)
        case Some(vs) => vs.value

  /** The entries of the namespace `prefix`. Read with settled reads: as `get` says, an ordinary read can miss a
    * registration that committed, and a scan cannot tell that it missed one. It waits for the transactions under way
    * on the nodes it reads
    */
  def scan(prefix: String): Future[List[(Key, Value)]] =
    val minKey = Key(s"$prefix.")
    // Boundary trick: '/' (0x2F) is the byte immediately after '.' (0x2E). Because
    // keys are byte-ordered and namespace keys have the form "<prefix>.<name>", the
    // range [ "<prefix>.", "<prefix>/" ) captures exactly the keys for this namespace
    // and excludes any sibling namespace whose name merely starts with the same text.
    val maxKey = Key(s"$prefix/")
    val buf = scala.collection.mutable.ListBuffer[(Key, Value)]()
    settledTkvl.foreachInRange(minKey, maxKey, (_, key, vs) => {
      buf += key -> vs.value
      Future.unit
    }).map(_ => buf.toList)

  /** Fails with KeyAlreadyExists if the key is taken. The requirement's abortAndThrow
   *  raises it directly, before this insert stages anything on the transaction.
   *
   *  The insert requires the revision of the tree node it goes into, which pins the transaction: `DoesNotExist`
   *  alone would let a replay register the key again after a later delete. Registrations are rare, so serializing
   *  the node's writers costs nothing.
   */
  def prepareRegister(key: Key, value: Value)(using tx: Transaction): Future[Unit] =
    tkvl.prepareSetPinned(key, value, PutRequirement.MustNotExist)

  /** Stages the removal of the key, which must hold `value`. Fails with NoSuchElementException if no entry holds the
    * key, and with OtherRegistration if it holds another value; neither stages anything. The entry is read with a
    * settled read, so both answers reflect every registration committed before the call.
    *
    * The delete requires the revision read, which pins the transaction. The commit fails if the entry has changed
    * since, and the delete itself fails with KeyNotAtRevision, aborting the transaction, if the ordinary read it goes
    * by does not yet show that revision. The caller retries either way.
    */
  def prepareUnregister(key: Key, value: Value)(using tx: Transaction): Future[Unit] =
    settledTkvl.get(key).flatMap:
      case None => Future.failed(new NoSuchElementException(key.toString))
      case Some(vs) =>
        if java.util.Arrays.equals(vs.value.bytes, value.bytes) then
          tkvl.prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> vs.revision))
        else
          Future.failed(Registry.OtherRegistration(key, vs.value))

  def register(key: Key, value: Value): Future[Unit] =
    client.retryStrategy.retryUntilSuccessful:
      tkvl.get(key).flatMap:
        case Some(vs) =>
          if java.util.Arrays.equals(vs.value.bytes, value.bytes) then
            Future.unit
          else
            throw StopRetrying(Registry.DuplicateRegistration(key, vs.value))
        case None =>
          client.transact: tx =>
            given Transaction = tx
            prepareRegister(key, value)
