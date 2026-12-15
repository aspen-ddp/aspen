package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ObjectRevision, Value}

/** One content entry of a KeyValue object a store holds. Its lock, if any, is in KVObjectState.keyLocks. Immutable:
  * KVObjectState caches its encoded size and relies on every change replacing an entry through its `content` setter
  */
class ValueState(val value: Value,
                 val revision: ObjectRevision,
                 val timestamp: HLCTimestamp)
