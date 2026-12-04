package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

class ValueState(var value: Value,
                 var revision: ObjectRevision,
                 var timestamp: HLCTimestamp,
                 var lockedToTransaction: Option[TransactionId]) {

}
