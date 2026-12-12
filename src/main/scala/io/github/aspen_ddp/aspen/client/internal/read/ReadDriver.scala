package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{ObjectState, ReadDriverClient, ReadError}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{ObjectPointer, ReadType}

import scala.concurrent.Future

trait ReadDriver {
  def readResult: Future[ObjectState]

  /** Called to begin the read process. Read messages must not be sent until this method is called */
  def begin(): Unit

  /** Makes this a settled read (ReadManager.read's `settled`). Called before `begin`, never after */
  def settle(): Unit

  /** Called to abandon the read. This calls should cancel all activity scheduled for the future */
  def shutdown(): Unit

  /** Called when a timed read's timeout expires (ReadManager.read). Fails an incomplete read with ReadTimeout and
    * stops it as completion does, so it sends no further requests. Does nothing once the read is complete */
  def timeOut(): Unit

  /** Returns True when all stores have been heard from */
  def receiveReadResponse(response:ReadResponse): Boolean

  /** Nanoseconds since the read started, on the clock `now` is read from. Used to order slow reads */
  def ageNanos(now: Long): Long = 0L

  /** The report line for this read if it is slow and due under the client's slow-operation policy. None once the read
    * is complete, or when not due */
  def slowSnapshot(now: Long): Option[String] = None
}

object ReadDriver {

  /**
    * objectPointer: ObjectPointer,
    * ida: IDA,
    * readUUID:UUID,
    * comment: String Comment describing purpose of the read for debug/trace logs
    * readType: ReadType
    */
  type Factory = (ReadDriverClient, ObjectPointer, IDA, UUID, String, ReadType) => ReadDriver

}
