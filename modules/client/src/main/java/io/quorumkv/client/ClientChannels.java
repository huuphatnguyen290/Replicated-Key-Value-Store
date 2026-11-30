package io.quorumkv.client;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import io.quorumkv.protocol.KeyValueServiceGrpc;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ClientChannels implements AutoCloseable {
    private static final Metadata.Key<String> TOKEN = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
    private final Map<String, KeyValueServiceGrpc.KeyValueServiceFutureStub> stubs = new LinkedHashMap<>();

    ClientChannels(List<Endpoint> endpoints, ClientOptions options) throws IOException {
        try {
            for (Endpoint endpoint : endpoints) {
                if (channels.containsKey(endpoint.id())) throw new IllegalArgumentException("Duplicate node ID");
                var builder = NettyChannelBuilder.forTarget(endpoint.address()).disableRetry()
                        .maxInboundMessageSize(16 * 1024 * 1024 + 65536);
                if (options.tls()) {
                    var ssl = GrpcSslContexts.forClient();
                    if (options.ca() != null) ssl.trustManager(options.ca().toFile());
                    if (options.certificate() != null) {
                        ssl.keyManager(options.certificate().toFile(), options.privateKey().toFile());
                    }
                    builder.sslContext(ssl.build());
                } else {
                    builder.usePlaintext();
                }
                var channel = builder.build();
                channels.put(endpoint.id(), channel);
                var stub = KeyValueServiceGrpc.newFutureStub(channel);
                if (!options.token().isEmpty()) {
                    var headers = new Metadata();
                    headers.put(TOKEN, "Bearer " + options.token());
                    stub = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
                }
                stubs.put(endpoint.id(), stub);
            }
        } catch (IOException | RuntimeException problem) {
            close();
            throw problem;
        }
    }

    KeyValueServiceGrpc.KeyValueServiceFutureStub stub(String node) {
        var stub = stubs.get(node);
        if (stub == null) throw new IllegalArgumentException("Unknown node " + node);
        return stub;
    }

    @Override public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
    }
}
