package org.aspen_ddp.aspen.amoebafs.impl.simple

import scala.language.implicitConversions
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.amoebafs.{File, FileHandle, PendingChanges, Timespec}
import org.aspen_ddp.aspen.amoebafs.error.WriteFailed
import scribe.Logging

import scala.collection.immutable.Queue
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

object SimpleFileHandle {

  /** An entry in the handle's write queue. Entries are applied to the file one at a time, in order. */
  private sealed trait PendingOp {
    def complete: Future[Unit]

    def fail(err: Throwable): Unit
  }

  private class PendingWrite(val writeNumber: Int,
                             var offset: Long,
                             var nbytes: Int,
                             var reversedBuffers: List[DataBuffer]) extends PendingOp {

    val completePromise: Promise[Unit] = Promise()

    def complete: Future[Unit] = completePromise.future

    def fail(err: Throwable): Unit = completePromise.failure(err)

    def endOffset: Long = offset + nbytes
  }

  /** A barrier: applied after every write queued before it and before every write queued after it. The
    * promise carries the file's background-deletion future.
    */
  private class PendingTruncate(val offset: Long) extends PendingOp {

    val truncatePromise: Promise[Future[Unit]] = Promise()

    def complete: Future[Unit] = truncatePromise.future.map(_ => ())(using ExecutionContext.parasitic)

    def fail(err: Throwable): Unit = truncatePromise.failure(err)
  }

}

/** If the currently queued number of bytes is less than writeBufferSize, the write method will
  *  enqueue the write operation and the returned future will complete immediately. Otherwise the
  *  future will complete once the the full write operation has been successfully committed. Files
  *  opened in 'direct I/O' should set the buffer size to zero to ensure all writes complete before
  *  returning.
  */
class SimpleFileHandle(
                        val file: File,
                        val writeBufferSize: Int) extends FileHandle with Logging {

  import SimpleFileHandle._

  given ExecutionContext = file.fs.executionContext

  private var writeQueue: Queue[PendingOp] = Queue()
  private var ocurrentWrite: Option[PendingOp] = None
  private var nbuffered: Int = 0
  private var writeCount: Int = 0
  // (file revision, offset, data). Valid only while the file is at that revision: a refresh that finds a change by
  // another writer moves it on
  private var readCache: Option[(ObjectRevision, Long, DataBuffer)] = None
  // Written while synchronized. Volatile so that `failed` reads it without this handle's lock
  @volatile private var writeError: Option[WriteFailed] = None

  // The sequence and time of the newest accepted write or truncate. The sequence starts at random, so that a handle
  // replacing a failed one does not repeat its sequences
  private var changeSequence: Long = java.util.concurrent.ThreadLocalRandom.current().nextLong()
  private var lastChange: Timespec = Timespec.now

  private def changeAccepted(): Unit = synchronized {
    changeSequence += 1
    lastChange = Timespec.now
  }

  def pendingChanges: Option[PendingChanges] = synchronized {
    val pending = ocurrentWrite.toList ++ writeQueue
    if pending.isEmpty then
      None
    else
      // Queued writes are still merged into, so their extents are read now
      val resize: List[Long => Long] = pending.map:
        case pt: PendingTruncate => _ => pt.offset
        case pw: PendingWrite =>
          val end = pw.endOffset
          size => math.max(size, end)
      Some(PendingChanges(changeSequence, lastChange, size => resize.foldLeft(size)((s, r) => r(s))))
  }

  /** Waits for the changes queued before the read, so that it sees them. If one of them fails, the read is served what
    * the file holds: the failure is reported to whoever waits for the write's durability (flush)
    */
  def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]] = synchronized {
    if ocurrentWrite.isEmpty && writeQueue.isEmpty then
      readStored(offset, nbytes)
    else
      flush().transformWith(_ => readStored(offset, nbytes))
  }

  // Always try to read a megabyte at a time and serve reads from the cached content if possible
  private def readStored(offset: Long, nbytes: Int): Future[Option[DataBuffer]] = synchronized {
    val odata = readCache match {
      case None => None
      case Some((revision, doffset, db)) =>
        if (revision == file.revision && offset >= doffset && offset + nbytes <= doffset + db.size)
          Some(db.slice((offset-doffset).toInt, nbytes))
        else
          None
    }

    odata match {
      case Some(db) => Future.successful(Some(db))
      case None =>
        val rsize = if (nbytes > 1024*1024) nbytes else 1024*1024
        val revision = file.revision
        file.read(offset, nbytes, rsize).map {
          case None => None

          case Some(data) =>
            synchronized {
              // Tagged with the revision from before the read: if the read refreshed the file, the next read misses
              // the cache once rather than serving content read under an older revision
              readCache = Some((revision, offset, data))
              if data.size >= nbytes then
                Some(data.slice(0, nbytes))
              else
                Some(data)
            }
        }
    }
  }

  /** Takes no lock: File.open calls it holding the file's lock, which this handle's operations take while holding the
    * handle's
    */
  def failed: Boolean = writeError.nonEmpty

  /** Queued behind this handle's buffered writes, and ahead of any written after it. */
  def truncate(offset: Long): Future[Future[Unit]] = synchronized {
    writeError match
      case Some(err) => Future.failed(err)
      case None =>
        readCache = None
        val pt = new PendingTruncate(offset)
        changeAccepted()
        writeQueue = writeQueue.enqueue(pt)
        beginNextWrite()
        pt.truncatePromise.future
  }

  /** Completes when every write queued so far is durable. Fails only for a write failure: a failed truncate
    * is reported to the truncate's caller.
    */
  def flush(): Future[Unit] = synchronized {
    writeError match
      case Some(err) => Future.failed(err)
      case None =>
        val last = if writeQueue.isEmpty then ocurrentWrite else writeQueue.lastOption
        last match
          case None => Future.unit
          case Some(op) => op.complete.transformWith { _ =>
            synchronized {
              writeError match
                case Some(err) => Future.failed(err)
                case None => Future.unit
            }
          }
  }

  def write(offset: Long, buffers: List[DataBuffer]): Future[Unit] = synchronized {
    writeError match
      case Some(err) => Future.failed(err)
      // A zero-byte write changes nothing
      case None if buffers.forall(_.size == 0) => Future.unit
      case None => enqueueWrite(offset, buffers)
  }

  private def enqueueWrite(offset: Long, buffers: List[DataBuffer]): Future[Unit] = synchronized {
    readCache = None

    val copies = buffers.map(_.copy())

    val wsize = copies.foldLeft(0)((sz, db) => sz + db.size)
    val rbuffers = copies.reverse

    nbuffered += wsize
    changeAccepted()

    // Merge only into the newest queued write. Merging into an older one would apply this write before the
    // queued writes behind it, letting their older data win wherever they overlap it.
    // Never merge across a truncate barrier.
    val newest = writeQueue.lastOption.collect { case pw: PendingWrite => pw }
    val pw = newest.filter(pw => pw.offset == offset + wsize || pw.endOffset == offset) match {
      case None =>
        writeCount += 1
        logger.debug(s"Queuing new write number $writeCount at offset $offset, end offset ${offset + wsize}.")
        val p = new PendingWrite(writeCount, offset, wsize, rbuffers)
        writeQueue = writeQueue.enqueue(p)
        p

      case Some(p) =>
        val ooff = p.offset
        val oend = p.offset + p.nbytes
        p.nbytes += wsize
        if (p.offset == offset + wsize) {
          p.reversedBuffers = p.reversedBuffers ++ rbuffers
          p.offset -= wsize
          logger.debug(s"Buffering write of $wsize bytes as Prepend to write number ${p.writeNumber} (off:$ooff, end:$oend). New (off:${p.offset}, end:${p.offset + p.nbytes})")
        } else {
          p.reversedBuffers = rbuffers ++ p.reversedBuffers
          logger.debug(s"Buffering write of $wsize bytes as Append  to write number ${p.writeNumber} (off:$ooff, end:$oend). New (off:${p.offset}, end:${p.offset + p.nbytes})")
        }
        p
    }

    beginNextWrite()

    if (nbuffered < writeBufferSize) {
      logger.debug(s"Returning immediately. $nbuffered < $writeBufferSize")
      Future.unit
    } else {
      logger.debug(s"Returning future to write completion ! $nbuffered < $writeBufferSize")
      pw.complete
    }
  }

  private def beginNextWrite(): Unit = synchronized {
    if (ocurrentWrite.isEmpty) {

      writeQueue.dequeueOption.foreach {
        case (pt: PendingTruncate, rest) =>
          writeQueue = rest
          ocurrentWrite = Some(pt)
          beginTruncate(pt)

        case (pw: PendingWrite, rest) =>
          writeQueue = rest
          ocurrentWrite = Some(pw)
          beginWrite(pw)
      }
    }
  }

  /** A failed truncate is reported to its caller only. It does not poison the handle: no buffered data was
    * lost, and the writes queued behind it are still applied in order.
    */
  private def beginTruncate(pt: PendingTruncate): Unit =
    file.truncate(pt.offset).onComplete { result =>
      synchronized {
        readCache = None
        ocurrentWrite = None
        pt.truncatePromise.complete(result)
        beginNextWrite()
      }
    }

  private def beginWrite(pw: PendingWrite): Unit = {

    def writeSome(offset: Long, buffers: List[DataBuffer]): Unit = {
      synchronized:
        readCache = None

      logger.debug(s"  write ${pw.writeNumber}: writeSome(offset=$offset, bufferCount=${buffers.length}, nbytes=${buffers.foldLeft(0)((sz,b) => sz+b.remaining())})")
      logger.trace {
        val sb = new StringBuilder
        buffers.foldLeft(offset) { (off, db) =>
          sb.append(s"    offset $off crc: ${db.hashString}\n")
          off + db.size
        }
        sb.toString
      }

      file.write(offset, buffers).onComplete {
        case Success((_, Nil)) =>
          synchronized {
            nbuffered -= pw.nbytes
            ocurrentWrite = None
            logger.debug(s"Completed write ${pw.writeNumber} at offset ${pw.offset}, endOffset ${pw.endOffset}")
            pw.completePromise.success(())
            beginNextWrite()
          }

        case Success((remainingOffset, remainingBuffers)) =>
          writeSome(remainingOffset, remainingBuffers)

        case Failure(cause) =>
          failWrites(pw, cause)
      }
    }

    logger.debug(s"Beginning write ${pw.writeNumber} at offset ${pw.offset}, endOffset ${pw.endOffset}, numBuffers: ${pw.reversedBuffers.size}")
    writeSome(pw.offset, pw.reversedBuffers.reverse)
  }

  /** Poisons the handle: fails the active write and every queued write, and makes the error sticky. */
  private def failWrites(pw: PendingWrite, cause: Throwable): Unit = synchronized {
    logger.error(s"Write ${pw.writeNumber} at offset ${pw.offset} to inode ${file.inodeNumber} failed: $cause")
    val err = WriteFailed(cause)
    writeError = Some(err)
    ocurrentWrite = None
    nbuffered = 0
    readCache = None
    pw.fail(err)
    writeQueue.foreach(_.fail(err))
    writeQueue = Queue()
  }

}
