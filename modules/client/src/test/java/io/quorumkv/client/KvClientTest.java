package io.quorumkv.client;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.quorumkv.protocol.*;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class KvClientTest {
    @Test void cancellationReachesAnActiveGrpcCall() throws Exception {
        var started = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var server = start(new KeyValueServiceGrpc.KeyValueServiceImplBase() {
            @Override public void get(GetRequest request, StreamObserver<Value> response) {
                Context.current().addListener(context -> cancelled.countDown(), Runnable::run);
                started.countDown();
            }
        });
        var options = new ClientOptions(java.time.Duration.ofSeconds(20), java.time.Duration.ofSeconds(10),
                1, 10, "", false, null, null, null);
        try (var client = new KvClient(List.of(endpoint("one", server)), options, "cancel-test")) {
            var operation = client.getAsync("key");
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertTrue(operation.cancel(false));
            assertTrue(cancelled.await(2, TimeUnit.SECONDS));
        } finally {
            stop(server);
        }
    }

    @Test void retryPreservesTheSameRequestIdentity() throws Exception {
        var observed = new AtomicReference<RequestId>();
        var first = start(new KeyValueServiceGrpc.KeyValueServiceImplBase() {
            @Override public void put(PutRequest request, StreamObserver<CommandResult> response) {
                observed.set(request.getId());
                var metadata = new Metadata();
                metadata.put(Metadata.Key.of("qkv-leader", Metadata.ASCII_STRING_MARSHALLER), "two");
                response.onError(Status.UNAVAILABLE.asRuntimeException(metadata));
            }
        });
        var next = start(new KeyValueServiceGrpc.KeyValueServiceImplBase() {
            @Override public void put(PutRequest request, StreamObserver<CommandResult> response) {
                boolean identical = request.getId().equals(observed.get());
                response.onNext(CommandResult.newBuilder().setApplied(identical).build());
                response.onCompleted();
            }
        });
        try (var client = KvClient.connect(List.of(endpoint("one", first), endpoint("two", next)))) {
            var id = client.nextRequestId();
            assertTrue(KvClient.await(client.putAsync(id, "key", ByteString.copyFromUtf8("value"))).getApplied());
            assertEquals(id, observed.get());
        } finally {
            stop(next);
            stop(first);
        }
    }

    private static Server start(BindableService service) throws Exception {
        return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(service).build().start();
    }

    private static Endpoint endpoint(String id, Server server) {
        return new Endpoint(id, "127.0.0.1:" + server.getPort());
    }

    private static void stop(Server server) throws InterruptedException {
        server.shutdownNow();
        assertTrue(server.awaitTermination(3, TimeUnit.SECONDS));
    }
}
