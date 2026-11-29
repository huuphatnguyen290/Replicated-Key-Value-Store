package io.quorumkv.server;

import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.AbstractStub;
import io.grpc.stub.MetadataUtils;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

final class RpcSecurity {
    private static final Metadata.Key<String> TOKEN = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private RpcSecurity() {}

    static ServerServiceDefinition protect(BindableService service, String token) {
        if (token.isEmpty()) return service.bindService();
        byte[] expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
        return ServerInterceptors.intercept(service, new ServerInterceptor() {
            @Override public <Q, S> ServerCall.Listener<Q> interceptCall(ServerCall<Q, S> call,
                    Metadata headers, ServerCallHandler<Q, S> next) {
                String received = headers.get(TOKEN);
                if (received != null && MessageDigest.isEqual(expected, received.getBytes(StandardCharsets.UTF_8))) {
                    return next.startCall(call, headers);
                }
                call.close(Status.UNAUTHENTICATED, new Metadata());
                return new ServerCall.Listener<>() {};
            }
        });
    }

    static <S extends AbstractStub<S>> S attach(S stub, String token) {
        if (token.isEmpty()) return stub;
        var metadata = new Metadata();
        metadata.put(TOKEN, "Bearer " + token);
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    }

    static void configure(NettyServerBuilder server, Settings.Tls tls) throws IOException {
        if (tls.certificate() == null) return;
        var context = GrpcSslContexts.forServer(tls.certificate().toFile(), tls.privateKey().toFile());
        if (tls.trust() != null) context.trustManager(tls.trust().toFile()).clientAuth(ClientAuth.REQUIRE);
        server.sslContext(context.build());
    }

    static void configure(NettyChannelBuilder channel, Settings.Tls tls) throws IOException {
        if (tls.trust() == null && tls.certificate() == null) {
            channel.usePlaintext();
            return;
        }
        var context = GrpcSslContexts.forClient();
        if (tls.trust() != null) context.trustManager(tls.trust().toFile());
        if (tls.certificate() != null) context.keyManager(tls.certificate().toFile(), tls.privateKey().toFile());
        channel.sslContext(context.build());
    }
}
