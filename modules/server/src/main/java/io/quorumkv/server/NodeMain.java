package io.quorumkv.server;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.quorumkv.engine.SegmentedJournal;
import io.quorumkv.raft.RaftNode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class NodeMain {
    private static final System.Logger LOG = System.getLogger(NodeMain.class.getName());

    private NodeMain() {}

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.from(System.getenv());
        var done = new CountDownLatch(1);
        try (var transport = new GrpcRaftTransport(settings);
             var journal = new SegmentedJournal(settings.data(), settings.segmentBytes());
             var node = recover(settings, journal, transport);
             var metrics = new NodeMetrics(node, settings)) {
            var internal = builder(settings.raftBind(), settings.raftPort(), settings.raft().appendBytes() + 64 * 1024);
            var external = builder(settings.bind(), settings.clientPort(), settings.limits().requestBytes());
            RpcSecurity.configure(internal, settings.raftTls());
            RpcSecurity.configure(external, settings.clientTls());
            Server raft = internal.addService(RpcSecurity.protect(new RaftRpc(node, settings), settings.raftToken())).build();
            Server client = external.addTransportFilter(metrics.clientConnections())
                    .addService(RpcSecurity.protect(new KeyValueRpc(node, settings, metrics),
                    settings.clientToken())).build();
            Thread shutdown = Thread.ofPlatform().unstarted(() -> {
                stop(client);
                stop(raft);
                try {
                    node.close();
                } catch (IOException failure) {
                    LOG.log(System.Logger.Level.ERROR, "event=shutdown_failure node_id=" + settings.raft().id(), failure);
                } finally {
                    done.countDown();
                }
            });
            try {
                raft.start();
                client.start();
                Runtime.getRuntime().addShutdownHook(shutdown);
                LOG.log(System.Logger.Level.INFO, "event=node_started node_id={0} client_port={1} raft_port={2}",
                        settings.raft().id(), settings.clientPort(), settings.raftPort());
                done.await();
            } finally {
                stop(client);
                stop(raft);
            }
        }
    }

    private static RaftNode recover(Settings settings, SegmentedJournal journal, GrpcRaftTransport transport)
            throws IOException {
        ClusterIdentity.verify(settings);
        return new RaftNode(settings.raft(), journal, transport);
    }

    private static NettyServerBuilder builder(String bind, int port, int messageBytes) {
        return NettyServerBuilder.forAddress(new InetSocketAddress(bind, port))
                .maxInboundMessageSize(messageBytes).maxInboundMetadataSize(8192).maxConcurrentCallsPerConnection(512);
    }

    private static void stop(Server server) {
        server.shutdown();
        try {
            if (!server.awaitTermination(2, TimeUnit.SECONDS)) server.shutdownNow();
        } catch (InterruptedException interrupted) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
