package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaRegistryTest {
    @TempDir
    Path temporary;

    @Test
    void tokenIsSingleUseAndSelectionRespectsCapacity() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String token = registry.newToken(60_000);
        assertTrue(registry.register("r1", key.getPublic(), token));
        assertFalse(
                registry.register("r2", KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPublic(), token));
        registry.heartbeat("r1", 900, 1_000);
        Settings settings = new Settings(8765, 2_000, 6_000, 10_000, 600_000, 3, 2, 4_000, 3, 100, 1.0, 1_000, 30_000);
        assertTrue(registry.reserve("a".repeat(64), 1, 1, Set.of(), settings).isEmpty(),
                "a margem deve excluir a réplica sem espaço");
    }

    @Test
    void weightedRendezvousFavorsFreeSpaceAndIsDeterministic() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        for (String id : List.of("r8", "r2", "r4", "r6")) {
            KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            assertTrue(registry.register(id, key.getPublic(), registry.newToken(60_000)));
        }
        registry.heartbeat("r8", 0, 8_000_000);
        registry.heartbeat("r2", 0, 2_000_000);
        registry.heartbeat("r4", 0, 4_000_000);
        registry.heartbeat("r6", 0, 6_000_000);
        Settings settings = new Settings(8765, 2_000, 6_000, 10_000, 600_000, 3, 2, 4_000, 3, 0, 1.0, 1_000, 30_000);

        Map<String, Integer> firstChoices = new java.util.HashMap<>();
        for (int i = 0; i < 5_000; i++) {
            String chunk = String.format("%064x", i);
            List<String> selected = registry.reserve(chunk, 1, 1, Set.of(), settings);
            assertEquals(1, selected.size());
            firstChoices.merge(selected.get(0), 1, Integer::sum);
            registry.release(selected.get(0), 1);
        }
        double r8 = firstChoices.get("r8") / 5_000.0;
        double r2 = firstChoices.get("r2") / 5_000.0;
        assertTrue(r8 > .35 && r8 < .45, "r8=" + r8);
        assertTrue(r2 > .06 && r2 < .14, "r2=" + r2);

        List<String> first = registry.reserve("f".repeat(64), 1, 3, Set.of(), settings);
        for (String id : first)
            registry.release(id, 1);
        List<String> second = registry.reserve("f".repeat(64), 1, 3, Set.of(), settings);
        assertEquals(first, second);
    }
}
