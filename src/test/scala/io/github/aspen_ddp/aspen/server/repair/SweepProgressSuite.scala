package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SweepProgressSuite extends AnyFunSuite with Matchers:

  import EntryVerdict.{Repaired, TooYoung, Unrepaired}
  import RepairTree.{Error, Unacked}

  private def key(n: Int): Key = Key(n.toLong)

  private def walked(progress: SweepProgress): Unit = RepairTree.values.foreach(progress.finished)

  test("it completes only once both walks have finished and every unrepaired entry is repaired"):
    val progress = SweepProgress()
    progress.record(Error, key(1), Unrepaired)
    progress.record(Unacked, key(2), Unrepaired)
    progress.finished(Error)
    progress.isFinished(Error) shouldBe true
    progress.isFinished(Unacked) shouldBe false
    progress.record(Error, key(1), Repaired)
    progress.record(Unacked, key(2), Repaired)
    withClue("one tree is not walked: ")(progress.complete shouldBe false)
    progress.record(Unacked, key(3), Unrepaired)
    progress.finished(Unacked)
    withClue("one entry is not repaired: ")(progress.complete shouldBe false)
    progress.unrepaired shouldBe Set((Unacked, key(3)))
    progress.record(Unacked, key(3), Repaired)
    progress.complete shouldBe true

  test("one key in both trees is two entries"):
    val progress = SweepProgress()
    walked(progress)
    progress.record(Error, key(1), Unrepaired)
    progress.record(Unacked, key(1), Unrepaired)
    progress.record(Error, key(1), Repaired)
    progress.unrepaired shouldBe Set((Unacked, key(1)))
    progress.complete shouldBe false

  test("an entry too young to repair does not hold it up"):
    val progress = SweepProgress()
    progress.record(Error, key(1), TooYoung)
    progress.record(Unacked, key(2), TooYoung)
    walked(progress)
    progress.unrepaired shouldBe empty
    progress.complete shouldBe true

  test("an entry found unrepaired and then rewritten stays unrepaired while it looks too young"):
    val progress = SweepProgress()
    progress.record(Error, key(1), Unrepaired)
    walked(progress)
    progress.record(Error, key(1), TooYoung)
    progress.complete shouldBe false
    progress.record(Error, key(1), Repaired)
    progress.complete shouldBe true

  test("with 1024 unrepaired entries it completes once they are repaired"):
    val progress = SweepProgress()
    (1 to 1024).foreach(n => progress.record(Error, key(n), Unrepaired))
    withClue("one it holds already takes no more room: ")(progress.record(Error, key(1), Unrepaired))
    walked(progress)
    progress.unrepaired.size shouldBe 1024
    (1 to 1024).foreach(n => progress.record(Error, key(n), Repaired))
    progress.complete shouldBe true

  test("the 1025th unrepaired entry makes it start over once both walks have finished"):
    val progress = SweepProgress()
    val part = progress.lap(Error).start()
    part.begin(key(1025))
    part.done(key(1025))
    (1 to 1025).foreach(n => progress.record(Error, key(n), Unrepaired))
    progress.unrepaired.size shouldBe 1024
    (1 to 1025).foreach(n => progress.record(Error, key(n), Repaired))
    progress.finished(Error)
    withClue("it goes on to the end first: ")(progress.isFinished(Error) shouldBe true)
    progress.finished(Unacked)
    progress.complete shouldBe false
    RepairTree.values.foreach: tree =>
      progress.isFinished(tree) shouldBe false
      progress.lap(tree).start().from shouldBe Key.AbsoluteMinimum
    withClue("the second time round nothing is forgotten: "):
      walked(progress)
      progress.complete shouldBe true

  test("an unrepaired entry that finds no room after both walks makes it start over"):
    val progress = SweepProgress(maxUnrepaired = 1)
    progress.record(Error, key(1), Unrepaired)
    walked(progress)
    progress.record(Unacked, key(2), Unrepaired)
    progress.record(Error, key(1), Repaired)
    progress.complete shouldBe false
    progress.isFinished(Error) shouldBe false
