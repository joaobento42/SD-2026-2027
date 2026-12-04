package tpf;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class LeaderReplicationTest {
    @TempDir
    Path temporary;

    @Test
    void sealedChunkIsStoredAndConfirmedByThreeAuthenticatedReplicas() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        String oldPort = System.getProperty("tpf.porto");
        String oldAck = System.getProperty("tpf.ackTimeoutMs");
        String oldMargin = System.getProperty("tpf.margemBytes");
        System.setProperty("tpf.porto", Integer.toString(port));
        System.setProperty("tpf.ackTimeoutMs", "150");
        System.setProperty("tpf.margemBytes", "0");
        LeaderBot leader = null;
        List<StoreReplica> replicas = new ArrayList<>();
        try {
            leader = new LeaderBot(temporary, 1, 64, 60_000);
            for (int i = 1; i <= 3; i++) {
                StoreReplica replica = new StoreReplica(port, "r" + i, leader.gerarTokenReplica());
                replicas.add(replica);
                assertTrue(replica.connectBlocking(3, TimeUnit.SECONDS));
            }
            for (StoreReplica replica : replicas)
                assertTrue(replica.authenticated.await(3, TimeUnit.SECONDS));
            Thread.sleep(100); // Os SUB e HB são enviados logo depois de OK na mesma ligação TCP.

            leader.registar("teste", "arquivo", "registo replicado");
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            ChunkCatalog.Snapshot entry = null;
            while (System.nanoTime() < end) {
                List<ChunkCatalog.Snapshot> catalogue = leader.catalogoAtual();
                if (!catalogue.isEmpty()) {
                    entry = catalogue.get(0);
                    if (entry.durable() && entry.replicas().size() == 3)
                        break;
                }
                Thread.sleep(25);
            }
            assertNotNull(entry);
            assertTrue(entry.durable());
            assertEquals(3, entry.replicas().size());
            for (StoreReplica replica : replicas) {
                assertEquals(1, replica.stores);
                assertNull(replica.error.get(), replica.error.get() == null ? "" : replica.error.get().toString());
            }
        } finally {
            for (StoreReplica replica : replicas)
                replica.close();
            if (leader != null)
                leader.close();
            restore("tpf.porto", oldPort);
            restore("tpf.ackTimeoutMs", oldAck);
            restore("tpf.margemBytes", oldMargin);
        }
    }

    private static void restore(String key, String value) {
        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }

    private static final class StoreReplica extends WebSocketClient {
        final String id;
        final String token;
        final KeyPair keys;
        final CountDownLatch authenticated = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        volatile int stores;

        StoreReplica(int port, String id, String token) throws Exception {
            super(new URI("ws://127.0.0.1:" + port));
            this.id = id;
            this.token = token;
            keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        }

        @Override
        public void onOpen(ServerHandshake handshake) {
            send("OLA;" + id + ";" + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()) + ";" + token);
        }

        @Override
        public void onMessage(String message) {
            try {
                String[] messageFields = message.split(";", 3);
                if ("DESAFIO".equals(messageFields[0])) {
                    Signature signature = Signature.getInstance("Ed25519");
                    signature.initSign(keys.getPrivate());
                    signature.update(("tpf-registo|" + id + "|" + messageFields[1]).getBytes(StandardCharsets.UTF_8));
                    send("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(signature.sign()));
                } else if ("OK".equals(messageFields[0])) {
                    send("SUB;tpf-r-" + id);
                    send("SUB;tpf-ctl");
                    send("PUB;tpf-lider;HB;" + id + ";0;1000000");
                    authenticated.countDown();
                } else if ("MSG".equals(messageFields[0]) && messageFields.length == 3) {
                    String[] store = messageFields[2].split(";", 4);
                    assertEquals("STORE", store[0]);
                    assertEquals(4, store.length);
                    assertEquals(3, new String(Base64.getDecoder().decode(store[2]), StandardCharsets.UTF_8).split(";",
                            -1).length);
                    byte[] ciphertext = Base64.getDecoder().decode(store[3]);
                    String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(ciphertext));
                    assertEquals(store[1], hash);
                    stores++;
                    send("PUB;tpf-lider;ACK;" + id + ";" + store[1] + ";" + hash);
                }
            } catch (Throwable failure) {
                error.compareAndSet(null, failure);
            }
        }

        @Override
        public void onClose(int code, String reason, boolean remote) {
        }

        @Override
        public void onError(Exception failure) {
            error.compareAndSet(null, failure);
        }
    }
}
