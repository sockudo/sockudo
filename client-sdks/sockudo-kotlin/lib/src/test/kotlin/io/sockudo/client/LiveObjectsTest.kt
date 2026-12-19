package io.sockudo.client

import kotlin.test.Test
import kotlin.test.assertEquals

class LiveObjectsTest {
    @Test
    fun patchesCopyTouchedMapsAndRejectIncompleteChanges() {
        val before = mapOf("map" to mapOf("entries" to mapOf("a/~" to 3)))
        val replace = mapOf("op" to "replace", "path" to "/map/entries/a~1~0", "value" to 7)
        val missing = mapOf("op" to "remove", "path" to "/map/entries/missing")
        assertEquals(null, applyObjectPatch(before, listOf(replace, missing)))
        assertEquals(3, before["map"]?.get("entries")?.get("a/~"))
        val after = applyObjectPatch(before, listOf(replace))
        assertEquals<Any?>(mapOf("map" to mapOf("entries" to mapOf("a/~" to 7))), after)
    }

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
