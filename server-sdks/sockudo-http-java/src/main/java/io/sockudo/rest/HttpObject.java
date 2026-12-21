package io.sockudo.rest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Channel-bound LiveObjects for synchronous or asynchronous Sockudo clients. */
public final class HttpObject<T> {
    private final SockudoAbstract<T> client;
    private final String base;

    HttpObject(SockudoAbstract<T> client, String channel) {
        this.client = client;
        this.base = "/channels/" + channel + "/object";
    }

    /** Fetch the compact root. */
    public T get() {
        return client.get(base);
    }

    /** Read a path or object ID. Use compact=false for a typed graph. */
    public T get(Map<String, String> params) {
        Map<String, String> query = new HashMap<>(params);
        String id = query.remove("objectId");
        if (id != null && !id.matches("[A-Za-z0-9_:@-]+")) {
            throw new IllegalArgumentException("Invalid object ID");
        }
        return client.get(id == null ? base : base + "/" + id, query);
    }

    /** Send one LiveObjects JSON operation. */
    public T publish(Map<String, ?> operation) {
        return publish(Collections.singletonList(operation));
    }

    /** Send an atomic batch. Missing operation IDs are generated once per publish for transport retries. */
    public T publish(List<? extends Map<String, ?>> operations) {
        List<Map<String, ?>> batch = new ArrayList<>(operations.size());
        String batchId = null;
        for (Map<String, ?> operation : operations) {
            if (operation.get("id") != null) {
                batch.add(operation);
                continue;
            }
            if (batchId == null) {
                batchId = SockudoAbstract.generateIdempotencyKey();
            }
            // Two identical increments in one batch are distinct writes, even for the same input map.
            Map<String, Object> copy = new LinkedHashMap<>(operation);
            copy.put("id", batchId + ":" + batch.size());
            batch.add(copy);
        }
        return client.post(base, SockudoAbstract.BODY_SERIALISER.toJson(batch));
    }

    /** Compute a map or counter ID from the exact initial value and a fresh nonce. */
    public Map<String, String> generateObjectId(Map<String, ?> create) {
        if (create.containsKey("mapCreate") == create.containsKey("counterCreate")) {
            throw new IllegalArgumentException("Expected mapCreate or counterCreate");
        }
        String kind = create.containsKey("mapCreate") ? "map" : "counter";
        String initial = SockudoAbstract.BODY_SERIALISER.toJson(create.get(kind + "Create"));
        String nonce = SockudoAbstract.generateBaseId();
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((initial + ":" + nonce).getBytes(StandardCharsets.UTF_8));
            String hash = Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
            return Map.of("objectId", kind + ":" + hash + "@" + System.currentTimeMillis(),
                    "initialValue", initial, "nonce", nonce);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is required", ex);
        }
    }
}
