package io.github.aspen_ddp.aspen.server.store.backend.rocksdb

import io.github.aspen_ddp.aspen.server.store.backend.rocksdb.RocksDBBackend.ResourceConfig
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ReadError}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.store.backend.{Completion, CompletionHandler, Read}
import io.github.aspen_ddp.aspen.server.TestDeviceIo
import io.github.aspen_ddp.aspen.server.host.{DeviceIo, ThreadedDeviceIo}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class RocksDBBackendResourcesSuite extends AnyFunSuite with Matchers:

  test("background pools cover every open database"):
    RocksDBBackend.threadAllocation(0) should be((1, 1))
    RocksDBBackend.threadAllocation(7) should be((7, 7))
    RocksDBBackend.threadAllocation(40) should be((40, 40))

  test("resolve derives unspecified values from the machine"):
    val rc = ResourceConfig.resolve()
    rc.memoryBytes should be > 0L
    rc.writeBufferBytes should be((rc.memoryBytes * ResourceConfig.DefaultWriteBufferFraction).toLong)

  test("resolve keeps explicitly specified values"):
    ResourceConfig.resolve(Some(1000L), Some(100L)) should be(ResourceConfig(1000L, 100L))

  test("invalid limits are rejected"):
    an [IllegalArgumentException] should be thrownBy ResourceConfig(0L, 0L)
    an [IllegalArgumentException] should be thrownBy ResourceConfig(100L, 200L)

  test("RocksDB writes run on the device data pool"):
    val dir = os.temp.dir()
    val io = new ThreadedDeviceIo(dir, DeviceIo.Config())
    try
      val storeId = StoreId(PoolId(new java.util.UUID(0, 3)), 0)
      RocksDBBackend.initializeStore(dir)
      val writer = new java.util.concurrent.atomic.AtomicReference[String]()
      val db = new BufferedConsistentRocksDB(dir)(using io.dataEc):
        override protected def writeBatch(opts: org.rocksdb.WriteOptions, batch: org.rocksdb.WriteBatch): Unit =
          writer.set(Thread.currentThread.getName)
          super.writeBatch(opts, batch)
      scala.concurrent.Await.result(db.put(Array[Byte](1), Array[Byte](2)), scala.concurrent.duration.Duration(10, "s"))
      writer.get should include("-io-")
      scala.concurrent.Await.result(db.close(), scala.concurrent.duration.Duration(10, "s"))
    finally
      io.close()
      os.remove.all(dir)

  test("decodeDBValue rejects an unknown object type byte"):
    an [RocksDBBackend.CorruptedObjectEncoding] should be thrownBy
      RocksDBBackend.decodeDBValue(Array[Byte](7, 0, 0, 0, 0))

  test("a read that fails in the database still completes"):
    val dir = os.temp.dir()
    try
      val storeId = StoreId(PoolId(new java.util.UUID(0, 1)), 0)
      RocksDBBackend.initializeStore(dir)
      val backend = new RocksDBBackend(dir, storeId, TestDeviceIo.of(dir))
      val completed = scala.concurrent.Promise[Completion]()
      backend.setCompletionHandler(new CompletionHandler:
        override def complete(op: Completion): Unit = completed.trySuccess(op))
      scala.concurrent.Await.result(backend.close(), scala.concurrent.duration.Duration(10, "s"))

      val ptr = DataObjectPointer(ObjectId(new java.util.UUID(0, 2)), storeId.poolId, Array[Byte]())
      backend.read(ptr)

      scala.concurrent.Await.result(completed.future, scala.concurrent.duration.Duration(10, "s")) match
        case r: Read => r.result should be(Right(ReadError.CorruptedObject))
        case other => fail(s"Expected a Read, got $other")
    finally
      os.remove.all(dir)

  test("a CURRENT file whose stat fails is an I/O error at open, never a lost database (SL-W23)"):
    val dir = os.temp.dir()
    val locked = os.temp.dir()
    try
      RocksDBBackend.initializeStore(dir)
      os.move(dir / RocksDBBackend.CurrentFile, locked / RocksDBBackend.CurrentFile)
      os.symlink(dir / RocksDBBackend.CurrentFile, locked / RocksDBBackend.CurrentFile)
      os.perms.set(locked, "rw-------")
      val t = intercept[Throwable](RocksDBBackend.openDatabase(dir))
      os.perms.set(locked, "rwx------")
      t shouldBe a[java.io.IOException]
      t should not be a[io.github.aspen_ddp.aspen.server.store.backend.BackendStateLost]
    finally
      os.perms.set(locked, "rwx------")
      os.remove.all(dir)
      os.remove.all(locked)

  test("a store directory without its database is lost, and open creates nothing (SL D5)"):
    val dir = os.temp.dir()
    try
      // A store whose RocksDB files are gone (an incomplete restore): only its config remains
      os.write(dir / "aspen-store-config.yaml", "store-id: x")
      val storeId = StoreId(PoolId(new java.util.UUID(0, 2)), 0)
      a[io.github.aspen_ddp.aspen.server.store.backend.BackendStateLost] should be thrownBy
        new RocksDBBackend(dir, storeId, TestDeviceIo.of(dir))
      os.list(dir).map(_.last) should be(Seq("aspen-store-config.yaml"))
    finally os.remove.all(dir)
