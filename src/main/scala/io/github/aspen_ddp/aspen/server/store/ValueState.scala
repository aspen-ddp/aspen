package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}

/** One content entry of a KeyValue object a store holds. Its lock, if any, is in KVObjectState.keyLocks */
class ValueState(var value: Value,
                 var revision: ObjectRevision,
                 var timestamp: HLCTimestamp) {

}
