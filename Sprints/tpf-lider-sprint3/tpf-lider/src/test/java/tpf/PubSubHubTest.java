package tpf;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import org.java_websocket.WebSocket;

class PubSubHubTest {
    @TempDir
    Path temporary;
    private PubSubHub hub;

    @AfterEach
    void stopHub() throws Exception {
        if (hub != null)
            hub.stop();
    }

    @Test
    void authenticatesAReplicaAndRejectsKeyReplacementAndTokenReuse() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        AtomicReference<String> delivered = new AtomicReference<>();
        CountDownLatch received = new CountDownLatch(1);
        hub = new PubSubHub(
                port,
                registry,
                registry::novaSessao,
                (source, sessionId, payload) -> {
                    delivered.set(source + ":" + payload);
                    received.countDown();
                });
        hub.start();

        String token = registry.newToken(60_000);
        TestReplica valid = new TestReplica(port, "r1", token,
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair());
        assertTrue(valid.connectBlocking(3, TimeUnit.SECONDS));
        assertEquals("OK", valid.awaitMessage("OK"));
        valid.send("SUB;tpf-r-r1");
        valid.send("PUB;tpf-lider;HB;r1;0;100;0;0;0");
        assertTrue(received.await(3, TimeUnit.SECONDS));
        assertEquals("r1:HB;r1;0;100;0;0;0", delivered.get());
        assertNotNull(registry.knownKey("r1"));

        TestReplica keyReplacement = new TestReplica(port, "r1", registry.newToken(60_000),
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair());
        assertTrue(keyReplacement.connectBlocking(3, TimeUnit.SECONDS));
        assertTrue(keyReplacement.closed.await(3, TimeUnit.SECONDS));
        assertFalse(keyReplacement.messages.contains("OK"));

        TestReplica reusedToken = new TestReplica(port, "r2", token,
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair());
        assertTrue(reusedToken.connectBlocking(3, TimeUnit.SECONDS));
        assertTrue(reusedToken.closed.await(3, TimeUnit.SECONDS));
        assertNull(registry.knownKey("r2"));
        valid.closeBlocking();
    }

    @Test
    void reconexaoSubstituiSessaoAnterior() throws Exception {

        int port;

        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }

        ReplicaRegistry registry = new ReplicaRegistry(temporary);

        LinkedBlockingQueue<String> delivered =
                new LinkedBlockingQueue<>();

        hub = new PubSubHub(
                port,
                registry,
                registry::novaSessao,
                (source, sessionId, payload) -> {
                    delivered.add(
                            source + ":" + sessionId + ":" + payload);
                });

        hub.start();

        KeyPair keys = KeyPairGenerator
                .getInstance("Ed25519")
                .generateKeyPair();

        String token = registry.newToken(60_000);

        TestReplica antiga =
                new TestReplica(port, "r1", token, keys);

        TestReplica nova =
                new TestReplica(port, "r1", null, keys);

        try {
            // Autenticar a primeira ligacao.
            assertTrue(antiga.connectBlocking(
                    3, TimeUnit.SECONDS));

            assertEquals("OK", antiga.awaitMessage("OK"));

            long sessaoAntiga =
                    registry.snapshot().get(0).sessionId;

            // Guardar a ligacao do lado do servidor.
            WebSocket ligacaoAntiga =
                    hub.getConnections().iterator().next();

            // Confirmar que a primeira sessao comunica.
            antiga.send("PUB;tpf-lider;HB;r1;10;1000;0;0;0");

            assertEquals(
                    "r1:" + sessaoAntiga
                            + ":HB;r1;10;1000;0;0;0",
                    delivered.poll(3, TimeUnit.SECONDS));

            // Reconectar com a mesma chave, sem novo token.
            assertTrue(nova.connectBlocking(
                    3, TimeUnit.SECONDS));

            assertEquals("OK", nova.awaitMessage("OK"));

            long sessaoNova =
                    registry.snapshot().get(0).sessionId;

            assertNotEquals(sessaoAntiga, sessaoNova);

            assertEquals(-1,
                    registry.snapshot().get(0).hb);

            // A ligacao anterior deve ser encerrada.
            assertTrue(antiga.closed.await(
                    3, TimeUnit.SECONDS));

            // Simular uma mensagem tardia da ligacao antiga.
            hub.onMessage(
                    ligacaoAntiga,
                    "PUB;tpf-lider;HB;r1;100;1000;0;0;0");

            assertTrue(delivered.isEmpty());

            // Simular um callback onClose tardio.
            hub.onClose(
                    ligacaoAntiga,
                    1000,
                    "sessao antiga",
                    false);

            // A nova sessao deve continuar registada.
            assertEquals(sessaoNova,
                    registry.snapshot().get(0).sessionId);

            // A nova ligacao deve continuar a comunicar.
            nova.send("PUB;tpf-lider;HB;r1;0;1000;0;0;0");

            assertEquals(
                    "r1:" + sessaoNova
                            + ":HB;r1;0;1000;0;0;0",
                    delivered.poll(3, TimeUnit.SECONDS));

        } finally {
            antiga.close();
            nova.close();
        }
    }

    private static final class TestReplica extends WebSocketClient {
        final String id;
        final String token;
        final KeyPair keys;
        final LinkedBlockingQueue<String> messages = new LinkedBlockingQueue<>();
        final CountDownLatch closed = new CountDownLatch(1);

        TestReplica(int port, String id, String token, KeyPair keys) throws Exception {
            super(new URI("ws://127.0.0.1:" + port));
            this.id = id;
            this.token = token;
            this.keys = keys;
        }

        @Override
        public void onOpen(ServerHandshake handshake) {
            if (token == null) {
                send("OLA;" + id);
            } else {
                send("OLA;" + id + ";"
                        + Base64.getEncoder()
                        .encodeToString(keys.getPublic().getEncoded())
                        + ";" + token);
            }
        }

        @Override
        public void onMessage(String message) {
            messages.add(message);
            if (message.startsWith("DESAFIO;")) {
                try {
                    String nonce = message.substring("DESAFIO;".length());
                    Signature signature = Signature.getInstance("Ed25519");
                    signature.initSign(keys.getPrivate());
                    signature.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
                    send("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(signature.sign()));
                } catch (Exception error) {
                    throw new AssertionError(error);
                }
            }
        }

        String awaitMessage(String expected) throws InterruptedException {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < end) {
                String message = messages.poll(100, TimeUnit.MILLISECONDS);
                if (expected.equals(message))
                    return message;
            }
            fail("Não chegou " + expected + "; mensagens=" + messages);
            return null;
        }

        @Override
        public void onClose(int code, String reason, boolean remote) {
            closed.countDown();
        }

        @Override
        public void onError(Exception error) {
        }
    }
}
