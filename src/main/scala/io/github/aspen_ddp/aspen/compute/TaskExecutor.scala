package io.github.aspen_ddp.aspen.compute

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.Key

import scala.concurrent.Future

trait TaskExecutor {
  def prepareTask(
                   taskType: DurableTaskFactory,
                   initialState: List[(Key, Array[Byte])])(using tx: Transaction): Future[Future[Option[AnyRef]]]

}
