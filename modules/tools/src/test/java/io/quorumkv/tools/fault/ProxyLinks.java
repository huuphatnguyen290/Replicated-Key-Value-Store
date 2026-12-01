package io.quorumkv.tools.fault;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.Set;

final class ProxyLinks {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final String address = System.getenv().getOrDefault("QKV_PROXY_URL", "http://127.0.0.1:8474");

    void partition(Set<String> group) throws Exception {
        for (int from = 1; from <= 5; from++) {
            for (int to = 1; to <= 5; to++) {
                if (from != to) {
                    boolean enabled = group.contains("node-" + from) == group.contains("node-" + to);
                    request("POST", path(from, to), "{\"enabled\":" + enabled + "}", 200);
                }
            }
        }
    }

    void heal() throws Exception { partition(Set.of()); }

    void latency(int from, int to, int delay, int jitter) throws Exception {
        toxic(from, to, "latency", "{\"latency\":" + delay + ",\"jitter\":" + jitter + "}");
    }

    void timeout(int from, int to, int duration) throws Exception {
        toxic(from, to, "timeout", "{\"timeout\":" + duration + "}");
    }

    void clear(int from, int to) throws Exception {
        request("DELETE", path(from, to) + "/toxics/fault", "", 204, 404);
    }

    private void toxic(int from, int to, String type, String attributes) throws Exception {
        request("POST", path(from, to) + "/toxics",
                "{\"name\":\"fault\",\"type\":\"" + type + "\",\"stream\":\"upstream\",\"attributes\":" + attributes + "}", 200, 201);
    }

    private static String path(int from, int to) { return "/proxies/n" + from + "-n" + to; }

    private void request(String method, String path, String body, int... codes) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(address + path)).timeout(Duration.ofSeconds(3))
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        for (int code : codes) if (response.statusCode() == code) return;
        throw new IOException("Proxy " + path + " returned " + response.statusCode() + " " + response.body());
    }
}
