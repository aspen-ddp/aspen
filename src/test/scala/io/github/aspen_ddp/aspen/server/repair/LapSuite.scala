package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class LapSuite extends AnyFunSuite with Matchers:

  private def key(n: Int): Key = Key(Array[Byte](7, n.toByte))
  private val min = Key(Array[Byte](7))
  private def justAfter(key: Key): Key = Key(key.bytes :+ 0.toByte)

  test("the next part starts at the lowest key begun but not done"):
    val lap = Lap(min)
    val part = lap.start()
    part.from shouldBe min
    (1 to 5).foreach(n => part.begin(key(n)))
    List(5, 1, 3).foreach(n => part.done(key(n)))
    lap.start().from shouldBe key(2)

  test("with every key done, in whatever order, the next part starts just after the last"):
    val lap = Lap(min)
    val part = lap.start()
    (1 to 5).foreach(n => part.begin(key(n)))
    List(5, 1, 3, 4, 2).foreach(n => part.done(key(n)))
    lap.start().from shouldBe justAfter(key(5))

  test("keys are ordered as the trees order them, by unsigned byte"):
    val lap = Lap(min)
    val part = lap.start()
    List(0x7f, 0x80, 0xff).foreach(n => part.begin(key(n)))
    part.done(key(0x7f))
    lap.start().from shouldBe key(0x80)

  test("a part that begins nothing leaves the position where it was"):
    val lap = Lap(min)
    val part = lap.start()
    part.begin(key(1))
    part.done(key(1))
    lap.start().from shouldBe justAfter(key(1))
    lap.start().from shouldBe justAfter(key(1))

  /** A lap whose next part starts at key(2) */
  private def lapAtKey2(): Lap =
    val lap = Lap(min)
    val part = lap.start()
    part.walking()
    (1 to 2).foreach: n =>
      part.reached()
      part.begin(key(n))
    part.done(key(1))
    lap.touch(List(key(1), key(2)))
    lap

  test("after a part whose walk reached no entry, however it ended, the next starts at the beginning of the same lap"):
    val lap = lapAtKey2()
    val part = lap.start()
    part.from shouldBe key(2)
    part.walking()
    lap.start().from shouldBe min
    lap.finish() shouldBe Set(key(1), key(2))

  test("a part whose walk reached an entry keeps the position, even if it began none"):
    val lap = lapAtKey2()
    val part = lap.start()
    part.walking()
    part.reached()
    lap.start().from shouldBe key(2)

  test("a part that never walked keeps the position"):
    val lap = lapAtKey2()
    lap.start()
    lap.start().from shouldBe key(2)

  test("a walk that reaches an entry after the next part has started changes nothing"):
    val lap = lapAtKey2()
    val hung = lap.start()
    hung.walking()
    val newer = lap.start()
    newer.walking()
    newer.reached()
    newer.begin(key(1))
    newer.done(key(1))
    hung.reached()
    hung.begin(key(4))
    hung.done(key(4))
    lap.start().from shouldBe justAfter(key(1))

  test("a finished lap starts again at the beginning, whatever its last part still does"):
    val lap = Lap(min)
    val part = lap.start()
    part.begin(key(1))
    part.done(key(1))
    lap.finish()
    part.begin(key(2))
    part.done(key(2))
    lap.start().from shouldBe min

  test("an older part that ends late does not move a newer one"):
    val lap = Lap(min)
    val old = lap.start()
    (1 to 5).foreach(n => old.begin(key(n)))
    old.done(key(1))
    val current = lap.start()
    current.from shouldBe key(2)
    (2 to 4).foreach(n => current.begin(key(n)))
    current.done(key(2))
    (2 to 5).foreach(n => old.done(key(n)))
    old.begin(key(6))
    lap.start().from shouldBe key(3)

  test("finish takes the keys touched since the last one"):
    val lap = Lap(min)
    lap.touch(List(key(1), key(2)))
    lap.start()
    lap.touch(List(key(3)))
    lap.finish() shouldBe Set(key(1), key(2), key(3))
    lap.touch(List(key(4)))
    lap.finish() shouldBe Set(key(4))
    lap.finish() shouldBe empty

  test("a key touched while laps end belongs to exactly one of them"):
    val lap = Lap(min)
    val keys = (0 until 20000).map(n => Key(n.toLong))
    val touching = new Thread(() => keys.foreach(k => lap.touch(List(k))))
    touching.start()
    var laps = List[Set[Key]]()
    while touching.isAlive do laps = lap.finish() :: laps
    touching.join()
    laps = lap.finish() :: laps
    laps.map(_.size).sum shouldBe keys.size
    laps.flatten.toSet shouldBe keys.toSet
