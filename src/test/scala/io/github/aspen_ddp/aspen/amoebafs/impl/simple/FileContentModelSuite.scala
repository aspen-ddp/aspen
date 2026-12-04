package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, FileSystem}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}

import scala.concurrent.Future
import scala.util.Random

/** Random writes, truncates and reads of a file, checked against an array that had the same changes. Segments and pages
  * are small, so that most operations cross their boundaries
  */
abstract class FileContentModelTests extends FilesSystemTestSuite:

  private val MaxSize = 150

  private def load(f: FileSystem, fptr: FilePointer): Future[SimpleFile] =
    f.readInode(fptr).map: (inode, _, revision) =>
      new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida, osegmentSize = Some(40),
        opageSize = Some(16))

  private def writeAll(file: SimpleFile, offset: Long, data: List[DataBuffer]): Future[Unit] =
    file.write(offset, data).flatMap: (remainingOffset, remaining) =>
      if remaining.isEmpty then Future.unit else writeAll(file, remainingOffset, remaining)

  private def check(file: SimpleFile, model: Array[Byte], offset: Int, nbytes: Int, step: String): Future[Unit] =
    file.read(offset, nbytes).map: odata =>
      withClue(s"$step, read of $nbytes at $offset: "):
        odata.get.getByteArray.toList should be (model.slice(offset, offset + nbytes).toList)
      ()

  private def run(seed: Int, steps: Int): Future[org.scalatest.compatible.Assertion] =
    val rnd = new Random(seed)

    // Alternates between two objects for the file, as two servers do. Each refreshes before it continues
    def step(i: Int, files: List[SimpleFile], model: Array[Byte], history: List[String]): Future[Unit] =
      if i == steps then
        Future.unit
      else
        val file = files(rnd.nextInt(files.size))
        val (op, updated, description) = rnd.nextInt(10) match
          case 0 =>
            val size = rnd.nextInt(MaxSize)
            (() => file.truncate(size).flatten, model.padTo(size, 0.toByte).take(size), s"truncate($size)")
          case _ =>
            val offset = if rnd.nextBoolean() then math.min(model.length, MaxSize - 1) else rnd.nextInt(MaxSize)
            val data = new Array[Byte](1 + rnd.nextInt(MaxSize - offset).min(60))
            rnd.nextBytes(data)
            val (a, b) = data.splitAt(rnd.nextInt(data.length))
            (() => writeAll(file, offset, List(DataBuffer(a), DataBuffer(b)).filter(_.size > 0)),
              model.padTo(offset, 0.toByte).patch(offset, data, data.length), s"write($offset, ${data.length})")
        val done = description :: history
        val clue = s"seed $seed, ${done.reverse.mkString(", ")}"
        for
          _ <- file.refresh()
          _ <- op()
          _ <- check(file, updated, rnd.nextInt(MaxSize), 1 + rnd.nextInt(MaxSize), clue)
          other = files(rnd.nextInt(files.size))
          _ <- other.refresh()
          _ <- check(other, updated, 0, MaxSize, clue)
          _ <- step(i + 1, files, updated, done)
        yield
          ()

    for
      f <- bootstrap()
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      a <- load(f, fptr)
      b <- load(f, fptr)
      _ <- step(0, List(a, b), Array(), Nil)
    yield
      succeed

  for seed <- 1 to 4 do
    atest(s"random changes of a file read back, seed $seed"):
      run(seed, 40)

class ReplicationFileContentModelSuite extends FileContentModelTests:
  override def testIda: IDA = Replication(3, 2)

class RandomAccessReedSolomonFileContentModelSuite extends FileContentModelTests:
  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 8)

/** Has no ranged reads or writes: files use whole segments */
class ReedSolomonFileContentModelSuite extends FileContentModelTests:
  override def testIda: IDA = ReedSolomon(5, 3, 4)
