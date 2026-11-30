package io.quorumkv.client;

import java.util.Arrays;
import java.util.List;

public record Endpoint(String id, String address) {
    public Endpoint {
        if (!id.matches("[a-zA-Z0-9_-]{1,32}") || address.isBlank()) {
            throw new IllegalArgumentException("Expected an endpoint with an ID and a host:port");
        }
    }

    public static List<Endpoint> parse(String endpoints) {
        return Arrays.stream(endpoints.split(",")).map(String::strip).map(text -> {
            String[] pair = text.split("=", 2);
            if (pair.length != 2) throw new IllegalArgumentException("Expected id=host:port");
            return new Endpoint(pair[0], pair[1]);
        }).toList();
    }

    public static List<Endpoint> localhost() {
        return parse("node-1=127.0.0.1:50051,node-2=127.0.0.1:50052,node-3=127.0.0.1:50053,"
                + "node-4=127.0.0.1:50054,node-5=127.0.0.1:50055");
    }
}
