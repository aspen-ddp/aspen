package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.IntegrationTestSuite

import scala.concurrent.{ExecutionContext, Future}

class TransactionFailureSuite extends IntegrationTestSuite:

  atest("abortAndThrow throws the reason it was given"):
    given ExecutionContext = executionContext
    val tx = client.newTransaction()
    val reason = new Exception("boom")

    val thrown = intercept[Exception](tx.abortAndThrow(reason))

    tx.result.failed.map: stored =>
      thrown should be theSameInstanceAs reason
      stored should be theSameInstanceAs reason

  atest("abort records the failure without throwing"):
    given ExecutionContext = executionContext
    val tx = client.newTransaction()
    val reason = new Exception("recorded")

    tx.abort(reason)

    tx.result.failed.map(_ should be theSameInstanceAs reason)

  atest("only the first reason is propagated"):
    given ExecutionContext = executionContext
    val tx = client.newTransaction()
    val first = new Exception("first")

    tx.abort(first)
    tx.abort(new Exception("second"))

    tx.result.failed.map(_ should be theSameInstanceAs first)

  atest("an aborted transaction carrying updates cannot commit"):
    given ExecutionContext = executionContext
    for
      before <- client.read(radicle)
      tx = client.newTransaction()
      _ = tx.setRefcount(radicle, before.refcount, before.refcount.increment())
      _ = tx.abort(new Exception("boom"))
      err <- tx.commit().failed
      after <- client.read(radicle)
    yield
      err.getMessage should be("boom")
      // The guard that matters: the update was staged before the abort and must not land.
      after.refcount should be(before.refcount)

  atest("isEmpty reports staged updates, not abort state"):
    given ExecutionContext = executionContext
    for
      before <- client.read(radicle)
      untouched = client.newTransaction()
      aborted = client.newTransaction()
      _ = aborted.setRefcount(radicle, before.refcount, before.refcount.increment())
      _ = aborted.abort(new Exception("boom"))
      _ <- aborted.commit().failed
    yield
      untouched.isEmpty should be(true)
      // The conflation this replaces: `valid` was false here, which read as "empty".
      aborted.isEmpty should be(false)

  atest("abort after commit throws AbortAfterCommit and does not affect the outcome"):
    given ExecutionContext = executionContext
    for
      before <- client.read(radicle)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ = tx.exclusiveLockRevision(radicle, before.revision)
      fcommit = tx.commit()
      reason = new Exception("too late")
      thrown = intercept[AbortAfterCommit](tx.abort(reason))
      _ <- fcommit
    yield
      thrown.reason should be theSameInstanceAs reason

  atest("a transaction requiring a revision another committed first aborts Stale"):
    given ExecutionContext = executionContext
    for
      before <- client.read(radicle)
      winner = client.newTransaction()
      _ = winner.bumpVersion(radicle, before.revision)
      _ <- winner.commit()
      loser = client.newTransaction()
      _ = loser.bumpVersion(radicle, before.revision)
      err <- loser.commit().failed
    yield
      err match
        case TransactionAborted(_, cause) => cause should be(AbortCause.Stale)
        case other => fail(s"expected TransactionAborted, got $other")

  atest("abortAndThrow after commit throws AbortAfterCommit"):
    given ExecutionContext = executionContext
    val tx = client.newTransaction()
    val fcommit = tx.commit()

    intercept[AbortAfterCommit](tx.abortAndThrow(new Exception("too late")))

    fcommit.map(_ => succeed)

  atest("modifications are rejected as soon as commit is called"):
    given ExecutionContext = executionContext
    for
      before <- client.read(radicle)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ = tx.exclusiveLockRevision(radicle, before.revision)
      fcommit = tx.commit()
      _ = intercept[PostCommitTransactionModification](tx.note("too late"))
      _ <- fcommit
    yield
      succeed

  atest("abort after commit of an already-aborted transaction is still a no-op"):
    given ExecutionContext = executionContext
    val tx = client.newTransaction()
    val first = new Exception("first")

    tx.abort(first)
    tx.commit()
    tx.abort(new Exception("second"))

    tx.result.failed.map(_ should be theSameInstanceAs first)

  atest("transactUntilSuccessful fails at once with UnpinnedTransaction instead of retrying"):
    given ExecutionContext = executionContext
    var attempts = 0
    for
      before <- client.read(radicle)
      err <- client.transactUntilSuccessful: tx =>
        attempts += 1
        tx.exclusiveLockRevision(radicle, before.revision)
        Future.successful(())
      .failed
    yield
      err shouldBe a[UnpinnedTransaction]
      attempts should be(1)

  atest("transactUntilSuccessful fails at once with BlindKeyValueWrite instead of retrying"):
    given ExecutionContext = executionContext
    var attempts = 0
    for
      err <- client.transactUntilSuccessful: tx =>
        attempts += 1
        tx.replaySafe("test")
        // An Insert that checks nothing of its key: refused by the builder
        tx.update(radicle, None, None, Nil,
          List(io.github.aspen_ddp.aspen.common.objects.Insert(io.github.aspen_ddp.aspen.common.objects.Key(Array[Byte](99)),
            Array[Byte](1))))
        Future.successful(())
      .failed
    yield
      err shouldBe a[BlindKeyValueWrite]
      attempts should be(1)

  atest("an unproven carried Insert fails the build with UnprovenCarriedRevision"):
    given ExecutionContext = executionContext
    import io.github.aspen_ddp.aspen.common.objects.{Insert, Key}
    for
      before <- client.read(radicle)
      tx = client.newTransaction()
      // Revision-moving, but no other object states the carried (key, revision)
      _ = tx.update(radicle, Some(before.revision), None, Nil,
        List(Insert(Key(Array[Byte](99)), Array[Byte](1), Some(before.revision))))
      err <- tx.commit().failed
      after <- client.read(radicle)
    yield
      err shouldBe a[UnprovenCarriedRevision]
      after.revision should be(before.revision)

  atest("transactUntilSuccessful fails at once with UnprovenCarriedRevision instead of retrying"):
    given ExecutionContext = executionContext
    import io.github.aspen_ddp.aspen.common.objects.{Insert, Key}
    var attempts = 0
    for
      before <- client.read(radicle)
      err <- client.transactUntilSuccessful: tx =>
        attempts += 1
        tx.update(radicle, Some(before.revision), None, Nil,
          List(Insert(Key(Array[Byte](99)), Array[Byte](1), Some(before.revision))))
        Future.successful(())
      .failed
    yield
      err shouldBe a[UnprovenCarriedRevision]
      attempts should be(1)

  atest("transactUntilSuccessfulWithRecovery fails at once with UnpinnedTransaction"):
    given ExecutionContext = executionContext
    var attempts = 0
    for
      before <- client.read(radicle)
      err <- client.transactUntilSuccessfulWithRecovery(_ => Future.unit): tx =>
        attempts += 1
        tx.exclusiveLockRevision(radicle, before.revision)
        Future.successful(())
      .failed
    yield
      err shouldBe a[UnpinnedTransaction]
      attempts should be(1)
