package io.sockudo.client

import kotlin.test.Test
import kotlin.test.assertEquals

class LiveObjectsTest {
    @Test
    fun nestedMapAndCounterBatch() {
        val ops = mutableListOf<Map<String, Any>>()
        val batch = BatchContext(emptyList(), ops)
        batch.set("game", LiveMap(mapOf("a.b" to LiveCounter())))
        batch.get("game").get("a.b").increment(2)
        assertEquals(3, ops.size)
        assertEquals("game.a\\.b", ops.last()["path"])
        assertEquals(mapOf("number" to 2), ops.last()["counterInc"] as? Map<*, *>)
    }
}
