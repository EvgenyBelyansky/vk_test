package ru.vk_test;

import io.tarantool.driver.api.TarantoolClient;
import io.tarantool.driver.api.TarantoolClientFactory;
import io.tarantool.driver.api.TarantoolResult;
import io.tarantool.driver.api.conditions.Conditions;
import io.tarantool.driver.api.tuple.TarantoolTuple;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public class TarantoolRepository implements AutoCloseable {
    private final TarantoolClient<TarantoolTuple, TarantoolResult<TarantoolTuple>> client;

    public TarantoolRepository() {
        this.client = TarantoolClientFactory.createClient()
                .withAddress("localhost", 3301)
                .withCredentials("guest", "")
                .build();
    }

    public CompletableFuture<Void> put(String key, byte[] value) {
        String script = """
                local key, value = ...
                box.space.KV:upsert({key, value}, {{'=', 2, value}})
                """;

        return client.eval(script, Arrays.asList(key, value))
                .thenApply(result -> null);
    }

    public CompletableFuture<Optional<byte[]>> get(String key) {
        return client.space("KV")
                .select(Conditions.indexEquals("primary", Collections.singletonList(key)))
                .thenApply(result -> {
                    if (result.isEmpty()) {
                        return Optional.empty();
                    }
                    TarantoolTuple tuple = result.get(0);
                    return tuple.getObject("value", byte[].class);
                });
    }

    public CompletableFuture<Boolean> delete(String key) {
        return client.space("KV")
                .delete(Conditions.indexEquals("primary", Collections.singletonList(key)))
                .thenApply(result -> !result.isEmpty());
    }

    public CompletableFuture<Map<String, byte[]>> range(String keySince, String keyTo) {
        String script = """
                local key_since, key_to = ...
                local result = {}
                local space = box.space.KV
                for _, tuple in space.index.primary:pairs() do
                    local key = tuple[1]
                    if key >= key_since and key <= key_to then
                        result[#result + 1] = {key, tuple[2]}
                    end
                end
                return result
                """;

        return client.eval(script, Arrays.asList(keySince, keyTo))
                .thenApply(result -> {
                    Map<String, byte[]> map = new LinkedHashMap<>();
                    if (result.isEmpty()) {
                        return map;
                    }

                    @SuppressWarnings("unchecked")
                    List<List<?>> pairs = (List<List<?>>) result.get(0);

                    if (pairs != null) {
                        for (List<?> pair : pairs) {
                            String k = (String) pair.get(0);
                            byte[] v = (byte[]) pair.get(1);
                            map.put(k, v);
                        }
                    }
                    return map;
                });
    }

    public CompletableFuture<Long> count() {
        return client.eval("return box.space.KV:count()")
                .thenApply(result -> {
                    if (result.isEmpty()) {
                        return 0L;
                    }
                    Number count = (Number) result.get(0);
                    return count.longValue();
                });
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (Exception e) {
            System.err.println("Ошибка в закрытии Tarantool клиента: " + e.getMessage());
        }
    }
}