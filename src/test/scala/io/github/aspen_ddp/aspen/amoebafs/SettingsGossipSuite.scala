package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class SettingsGossipSuite extends AnyFunSuite with Matchers:

  private val fileSystem = new UUID(1, 2)
  private val directory = new DirectoryPointer(5, DataObjectPointer(ObjectId(new UUID(3, 4)), PoolId(new UUID(5, 6))))
  private val other = new DirectoryPointer(6, DataObjectPointer(ObjectId(new UUID(7, 8)), PoolId(new UUID(5, 6))))

  test("a message round trips"):
    val data = SettingsGossip.encode(fileSystem, directory.pointer.id)
    data.length should be (32)
    SettingsGossip.decode(data) should be (Some((fileSystem, directory.pointer.id)))

  test("a message of another length is malformed"):
    for length <- List(0, 31, 33) do
      SettingsGossip.decode(new Array[Byte](length)) should be (None)

  test("the listener invalidates the directory named, and only for its own filesystem"):
    given ExecutionContext = ExecutionContext.parasitic
    val cache = new DirectorySettingsCache()
    val listener = new SettingsGossip.Listener(fileSystem, cache)
    listener.messageTypes should be (Set(SettingsGossip.MessageType))

    /** The directories that are not cached. They are afterwards */
    def uncached(): List[Long] =
      var reads: List[Long] = Nil
      for d <- List(directory, other) do
        cache.chain(d): p =>
          reads = reads :+ p.number
          Future.successful((DirectorySettings(), None))
      reads

    def receive(data: Array[Byte]): Unit = listener.onGossipReceived(SettingsGossip.MessageType, data)

    uncached() should be (List(5, 6))
    uncached() should be (Nil)

    receive(SettingsGossip.encode(new UUID(9, 9), directory.pointer.id))
    receive(Array())
    receive(SettingsGossip.encode(fileSystem, directory.pointer.id).take(31))
    receive(SettingsGossip.encode(fileSystem, directory.pointer.id) :+ 0.toByte)
    uncached() should be (Nil)

    receive(SettingsGossip.encode(fileSystem, directory.pointer.id))
    uncached() should be (List(5))
