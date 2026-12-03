package io.quorumkv.server;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class ClusterIdentityTest {
    @TempDir Path data;

    @Test void reopensTheSameVoterAndRejectsAChangedVoterOrMembership() throws Exception {
        var first = config("node-1", 3, "node-2=localhost:7002,node-3=localhost:7003");
        ClusterIdentity.verify(first);
        assertDoesNotThrow(() -> ClusterIdentity.verify(first));

        var changedVoter = config("node-2", 3, "node-1=localhost:7001,node-3=localhost:7003");
        assertThrows(IOException.class, () -> ClusterIdentity.verify(changedVoter));
        var changedMembers = config("node-1", 3, "node-4=localhost:7004,node-5=localhost:7005");
        assertThrows(IOException.class, () -> ClusterIdentity.verify(changedMembers));
    }

    @Test void rejectsDuplicateAddressesInTheStaticConfiguration() {
        assertThrows(IllegalArgumentException.class,
                () -> config("node-1", 3, "node-2=localhost:7002,node-3=localhost:7002"));
    }

    private Settings config(String id, int voters, String peers) throws IOException {
        return Settings.from(Map.of("QKV_DATA", data.toString(), "QKV_NODE_ID", id, "QKV_PEERS", peers,
                "QKV_VOTERS", Integer.toString(voters)));
    }
}
