package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.network.Codec

import com.google.protobuf.ByteString

import java.util.UUID

/** Payload types carried in the `encodedContent` of a ServiceMessage addressed to the
 *  SystemTaskExecutorService. Best-effort wake-ups; correctness comes from polling. */
sealed trait SystemTaskMessage

case class NewSystemTaskAdded(taskId: UUID) extends SystemTaskMessage
case class SystemTaskComplete(taskId: UUID) extends SystemTaskMessage

/** To be forwarded to the host that runs the task (`AspenClient.sendSystemTaskMessage`) */
final case class MessageForSystemTask(taskId: UUID, content: Array[Byte]) extends SystemTaskMessage:
  override def equals(other: Any): Boolean = other match
    case o: MessageForSystemTask => taskId == o.taskId && java.util.Arrays.equals(content, o.content)
    case _ => false

  override def hashCode(): Int = java.util.Objects.hash(taskId, java.util.Arrays.hashCode(content))

object MessageForSystemTask:
  /** The most `content` a message may carry, in bytes */
  val MaxContentSize: Int = 8 * 1024

object SystemTaskMessage:

  def encode(m: SystemTaskMessage): Array[Byte] =
    val proto = m match
      case NewSystemTaskAdded(taskId) =>
        codec.SystemTaskMessage(codec.SystemTaskMessage.Msg.NewSystemTaskAdded(
          codec.NewSystemTaskAdded(taskId = Some(Codec.encodeUUID(taskId)))))
      case SystemTaskComplete(taskId) =>
        codec.SystemTaskMessage(codec.SystemTaskMessage.Msg.SystemTaskComplete(
          codec.SystemTaskComplete(taskId = Some(Codec.encodeUUID(taskId)))))
      case MessageForSystemTask(taskId, content) =>
        codec.SystemTaskMessage(codec.SystemTaskMessage.Msg.MessageForSystemTask(
          codec.MessageForSystemTask(taskId = Some(Codec.encodeUUID(taskId)), content = ByteString.copyFrom(content))))
    proto.toByteArray

  def decode(bytes: Array[Byte]): SystemTaskMessage =
    val proto = codec.SystemTaskMessage.parseFrom(bytes)
    proto.msg match
      case codec.SystemTaskMessage.Msg.NewSystemTaskAdded(m) =>
        NewSystemTaskAdded(Codec.decodeUUID(m.taskId.get))
      case codec.SystemTaskMessage.Msg.SystemTaskComplete(m) =>
        SystemTaskComplete(Codec.decodeUUID(m.taskId.get))
      case codec.SystemTaskMessage.Msg.MessageForSystemTask(m) =>
        MessageForSystemTask(Codec.decodeUUID(m.taskId.get), m.content.toByteArray)
      case codec.SystemTaskMessage.Msg.Empty =>
        throw new IllegalArgumentException("Empty SystemTaskMessage")
