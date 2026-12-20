package io.sockudo.rest;

import com.google.gson.JsonArray;
import com.google.gson.JsonParser;
import io.sockudo.rest.data.Result.Status;
import org.apache.http.HttpEntityEnclosingRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.bootstrap.HttpServer;
import org.apache.http.impl.bootstrap.ServerBootstrap;
import org.apache.http.util.EntityUtils;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class HttpObjectRetryTest {
    @Test
    void retriesReuseOperationIdsAndNewPublishesGetFreshOnes() throws Exception {
        List<String> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = ServerBootstrap.bootstrap()
                .setLocalAddress(InetAddress.getByName("127.0.0.1"))
                .registerHandler("/*", (request, response, context) -> {
                    var entity = ((HttpEntityEnclosingRequest) request).getEntity();
                    bodies.add(EntityUtils.toString(entity, StandardCharsets.UTF_8));
                    // Simulate an upstream committing a write before its gateway returns 503.
                    response.setStatusCode(bodies.size() % 2 == 1 ? 503 : 200);
                    response.setEntity(new StringEntity("{}"));
                }).create();
        server.start();
        try (var sync = new Sockudo("app", "key", "secret");
             var async = new SockudoAsync("app", "key", "secret")) {
            String host = "127.0.0.1:" + server.getLocalPort();
            sync.setHost(host);
            async.setHost(host);
            var inc = Map.of("path", "score", "counterInc", Map.of("number", 1));
            var keyed = Map.of("id", "caller", "path", "score", "counterInc", Map.of("number", 2));
            var votes = sync.object("votes");
            assertEquals(Status.SUCCESS, votes.publish(List.of(inc, inc, keyed)).getStatus());
            assertEquals(Status.SUCCESS, votes.publish(inc).getStatus());
            assertEquals(Status.SUCCESS, async.object("votes").publish(inc).get(10, TimeUnit.SECONDS).getStatus());
        } finally {
            server.stop();
        }

        assertEquals(6, bodies.size());
        for (int i = 0; i < bodies.size(); i += 2) {
            assertEquals(bodies.get(i), bodies.get(i + 1));
        }
        JsonArray batch = JsonParser.parseString(bodies.get(0)).getAsJsonArray();
        String first = id(batch, 0);
        assertNotEquals(first, id(batch, 1));
        assertEquals("caller", id(batch, 2));
        assertNotEquals(first, id(JsonParser.parseString(bodies.get(2)).getAsJsonArray(), 0));
        assertNotEquals(first, id(JsonParser.parseString(bodies.get(4)).getAsJsonArray(), 0));
    }

    private static String id(JsonArray batch, int index) {
        var op = batch.get(index).getAsJsonObject();
        assertTrue(op.has("id"));
        String id = op.get("id").getAsString();
        assertFalse(id.isEmpty());
        return id;
    }
}
