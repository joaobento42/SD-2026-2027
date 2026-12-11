package tpf.replica;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ReplicaServiceTest {
    @TempDir
    Path temporary;

    @Test
    void storesOnlyVerifiedCiphertextThenAcknowledges() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        byte[] ciphertext = "bytes cifrados de teste".getBytes(StandardCharsets.UTF_8);
        String chunkId = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(ciphertext));
        String header = "1;" + Base64.getEncoder().encodeToString(new byte[32]) + ";"
                + Base64.getEncoder().encodeToString(new byte[12]);
        FakeHub hub = new FakeHub(port, chunkId, header, ciphertext);
        hub.start();
        String previousBase = System.getProperty("tpf.replicaBaseDir");
        System.setProperty("tpf.replicaBaseDir", temporary.toString());
        ReplicaService service = new ReplicaService("r1", new URI("ws://127.0.0.1:" + port), 1_000_000, "token");
        try {
            service.start();
            assertTrue(hub.acknowledged.await(4, TimeUnit.SECONDS));
            assertEquals("ACK;r1;" + chunkId + ";" + chunkId, hub.ack);
            Path chunks = temporary.resolve("dados-replica-r1/chunks");
            assertArrayEquals(ciphertext, Files.readAllBytes(chunks.resolve(chunkId + ".bin")));
            assertEquals(header, Files.readString(chunks.resolve(chunkId + ".hdr")));
            assertEquals("1000000", Files.readString(chunks.getParent().resolve("quota-bytes.txt")).trim());
        } finally {
            service.close();
            hub.stop();
            if (previousBase == null)
                System.clearProperty("tpf.replicaBaseDir");
            else
                System.setProperty("tpf.replicaBaseDir", previousBase);
        }
    }

    @Test
    void falha3EmiteAckAntesDePersistirOuRejeitarCopiaIncompleta() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        byte[] ciphertext = "bytes cifrados de teste".getBytes(StandardCharsets.UTF_8);
        String chunkId = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(ciphertext));
        String header = "1;" + Base64.getEncoder().encodeToString(new byte[32]) + ";"
                + Base64.getEncoder().encodeToString(new byte[12]);
        Path chunks = Files.createDirectories(temporary.resolve("dados-replica-r1/chunks"));
        byte[] invalido = {42};
        Files.write(chunks.resolve(chunkId + ".bin"), invalido);
        FakeHub hub = new FakeHub(port, chunkId, header, ciphertext);
        hub.start();
        String previousBase = System.getProperty("tpf.replicaBaseDir");
        try (var propriedades = new PropriedadesFalhaTeste()) {
            propriedades.ativar(3);
            System.setProperty("tpf.replicaBaseDir", temporary.toString());
            ReplicaService service = new ReplicaService(
                    "r1", new URI("ws://127.0.0.1:" + port), 1_000_000, "token");
            try {
                service.start();
                assertTrue(hub.acknowledged.await(4, TimeUnit.SECONDS));
                assertEquals("ACK;r1;" + chunkId + ";" + chunkId, hub.ack);
                assertArrayEquals(invalido, Files.readAllBytes(chunks.resolve(chunkId + ".bin")));
                assertFalse(Files.exists(chunks.resolve(chunkId + ".hdr")));
            } finally {
                service.close();
                hub.stop();
            }
        } finally {
            if (previousBase == null) System.clearProperty("tpf.replicaBaseDir");
            else System.setProperty("tpf.replicaBaseDir", previousBase);
        }
    }

    private static final class FakeHub extends WebSocketServer {
        final String id;
        final String header;
        final byte[] ciphertext;
        final CountDownLatch acknowledged = new CountDownLatch(1);
        volatile String ack;

        FakeHub(int port, String id, String header, byte[] ciphertext) {
            super(new InetSocketAddress(port));
            this.id = id;
            this.header = header;
            this.ciphertext = ciphertext;
        }

        @Override
        public void onOpen(WebSocket connection, ClientHandshake handshake) {
        }

        @Override
        public void onClose(WebSocket connection, int code, String reason, boolean remote) {
        }

        @Override
        public void onError(WebSocket connection, Exception error) {
        }

        @Override
        public void onStart() {
        }

        @Override
        public void onMessage(WebSocket connection, String message) {
            if (message.startsWith("OLA;"))
                connection.send("DESAFIO;" + Base64.getEncoder().encodeToString(new byte[32]));
            else if (message.startsWith("PROVA;"))
                connection.send("OK");
            else if (message.equals("SUB;tpf-r-r1")) {
                connection.send("MSG;tpf-r-r1;STORE;" + id + ";"
                        + Base64.getEncoder().encodeToString(header.getBytes(StandardCharsets.UTF_8)) + ";"
                        + Base64.getEncoder().encodeToString(ciphertext));
            } else if (message.startsWith("PUB;tpf-lider;ACK;")) {
                ack = message.substring("PUB;tpf-lider;".length());
                acknowledged.countDown();
            }
        }
    }
}
