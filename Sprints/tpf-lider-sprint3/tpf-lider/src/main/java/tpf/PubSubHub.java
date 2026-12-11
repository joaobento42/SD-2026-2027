package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.framing.PingFrame;
import org.java_websocket.framing.Framedata;
import java.nio.ByteBuffer;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

public final class PubSubHub extends WebSocketServer {

    private enum Phase {
        NOVA, DESAFIADA, AUTENTICADA
    }

    private static final class Session {
        volatile Phase phase = Phase.NOVA;
        String id;
        String token;
        String nonce;
        PublicKey offeredKey;
        long sessionId;
        final HeartbeatMonitor latencia = new HeartbeatMonitor();
    }

    @FunctionalInterface
    public interface LeaderReceiver {
        void receive(
                String replicaId,
                long sessionId,
                String mensagem);
    }

    private final ReplicaRegistry registry;
    private final CountDownLatch iniciado = new CountDownLatch(1);

    private final Map<WebSocket, Session> sessions =
            new ConcurrentHashMap<>();

    private final Map<String, Set<WebSocket>> subscriptions =
            new ConcurrentHashMap<>();

    private final LeaderReceiver leaderReceiver;

    private final BiConsumer<String, Long> onAuthenticated;

    private final Object sessionLock = new Object();

    private final Map<String, WebSocket> activeSessions =
            new ConcurrentHashMap<>();

    private long nextSessionId = 0;
    private final AtomicLong idsPing = new AtomicLong();
    private volatile long timeoutPingNanos = TimeUnit.SECONDS.toNanos(4);

    private final SecureRandom random = new SecureRandom();


    // CONSTRUTOR

    public PubSubHub(
            int port,
            ReplicaRegistry registry,
            BiConsumer<String, Long> onAuthenticated,
            LeaderReceiver leaderReceiver) {

        super(new InetSocketAddress(port));

        this.registry = registry;
        this.onAuthenticated = onAuthenticated;
        this.leaderReceiver = leaderReceiver;
    }


    // ABERTURA E ENCERRAMENTO DE LIGACOES

    @Override
    public void onOpen(
            WebSocket connection,
            ClientHandshake handshake) {

        sessions.put(connection, new Session());
    }

    @Override
    public void onClose(
            WebSocket connection,
            int code,
            String reason,
            boolean remote) {

        synchronized (sessionLock) {

            Session session = sessions.remove(connection);

            if (session != null
                    && session.id != null
                    && activeSessions.remove(
                    session.id, connection)) {

                registry.terminarSessao(
                        session.id, session.sessionId);
            }

            subscriptions.values().forEach(
                    subscribers ->
                            subscribers.remove(connection));
        }
    }

    @Override
    public void onError(
            WebSocket connection, Exception error) {

        System.err.println("Hub: " + error.getMessage());
    }

    @Override
    public void onStart() {
        iniciado.countDown();
        System.out.println("PubSubHub em " + getAddress());
    }

    // Permite aos testes aguardar a abertura real da porta efemera.
    boolean aguardarInicio(long prazo, TimeUnit unidade) throws InterruptedException {
        return iniciado.await(prazo, unidade);
    }

    private void reject(
            WebSocket connection, String reason) {

        System.err.println("ERRO protocolo: " + reason);

        connection.close(1008, reason);
    }


    // RECECAO DE MENSAGENS

    @Override
    public void onMessage(
            WebSocket connection, String message) {

        try {
            Session session = sessions.get(connection);

            if (session == null) {
                reject(connection, "sessao inexistente");
                return;
            }

            if (session.phase == Phase.NOVA) {

                receiveHello(connection, session, message);

            } else if (session.phase == Phase.DESAFIADA) {

                receiveProof(connection, session, message);

            } else {

                receiveAuthenticated(
                        connection, session, message);
            }

        } catch (Exception error) {

            reject(connection, "mensagem invalida");
        }
    }


    // AUTENTICACAO - OLA

    private void receiveHello(
            WebSocket connection,
            Session session,
            String message) throws Exception {

        String[] fields = message.split(";", -1);

        if (!"OLA".equals(fields[0])
                || (fields.length != 2 && fields.length != 4)
                || !validId(fields[1])) {

            reject(connection, "OLA invalido");
            return;
        }

        session.id = fields[1];

        PublicKey registeredKey =
                registry.knownKey(session.id);

        if (registeredKey != null) {

            if (fields.length != 2) {
                reject(connection,
                        "OLA de replica ja registada contem chave/token");
                return;
            }

            session.offeredKey = registeredKey;

        } else {

            if (fields.length != 4
                    || fields[2].isBlank()
                    || fields[3].isBlank()) {

                reject(connection, "registo sem chave ou token");
                return;
            }

            session.offeredKey =
                    KeyFactory.getInstance("Ed25519")
                            .generatePublic(
                                    new X509EncodedKeySpec(
                                            Base64.getDecoder()
                                                    .decode(fields[2])));

            session.token = fields[3];
        }

        byte[] nonce = new byte[32];

        random.nextBytes(nonce);

        session.nonce =
                Base64.getEncoder().encodeToString(nonce);

        session.phase = Phase.DESAFIADA;

        connection.send("DESAFIO;" + session.nonce);
    }


    // AUTENTICACAO - PROVA

    private void receiveProof(
            WebSocket connection,
            Session session,
            String message) throws Exception {

        String[] fields = message.split(";", -1);

        if (fields.length != 3
                || !"PROVA".equals(fields[0])
                || !session.id.equals(fields[1])) {

            reject(connection, "PROVA invalida");
            return;
        }

        Signature signature =
                Signature.getInstance("Ed25519");

        signature.initVerify(session.offeredKey);

        signature.update(
                ("tpf-registo|" + session.id + "|" + session.nonce)
                        .getBytes(StandardCharsets.UTF_8));

        if (!signature.verify(
                Base64.getDecoder().decode(fields[2]))) {

            reject(connection, "prova criptografica invalida");
            return;
        }

        PublicKey registeredKey =
                registry.knownKey(session.id);

        if (registeredKey == null) {

            if (!registry.register(
                    session.id,
                    session.offeredKey,
                    session.token)) {

                reject(connection,
                        "token invalido, expirado ou ja usado");

                return;
            }

        } else if (!MessageDigest.isEqual(
                registeredKey.getEncoded(),
                session.offeredKey.getEncoded())) {

            reject(connection,
                    "chave da replica nao corresponde ao ID");

            return;
        }

        WebSocket anterior;

        synchronized (sessionLock) {

            if (sessions.get(connection) != session
                    || !connection.isOpen()) {
                return;
            }

            long novaSessao =
                    nextSessionId =
                            Math.incrementExact(nextSessionId);

            anterior = activeSessions.get(session.id);

            // Atualizar primeiro o registry.
            onAuthenticated.accept(
                    session.id, novaSessao);

            session.sessionId = novaSessao;

            session.phase = Phase.AUTENTICADA;

            activeSessions.put(session.id, connection);

            if (anterior != null && anterior != connection) {

                subscriptions.values().forEach(
                        subscribers ->
                                subscribers.remove(anterior));
            }
        }

        // Fechar a ligacao antiga fora do lock.
        if (anterior != null && anterior != connection) {

            anterior.close(
                    1000, "substituida por nova ligacao");
        }

        connection.send("OK");
    }


    // MENSAGENS AUTENTICADAS

    private void receiveAuthenticated(
            WebSocket connection,
            Session session,
            String message) {

        String[] fields = message.split(";", 3);

        synchronized (sessionLock) {

            if (sessions.get(connection) != session
                    || session.phase != Phase.AUTENTICADA
                    || activeSessions.get(session.id) != connection) {

                System.err.println(
                        "Mensagem de sessao substituida: "
                                + session.id);

                return;
            }

            if (fields.length == 2
                    && "SUB".equals(fields[0])
                    && (fields[1].equals("tpf-r-" + session.id)
                    || fields[1].equals("tpf-ctl"))) {

                subscriptions.computeIfAbsent(
                        fields[1],
                        ignored -> ConcurrentHashMap.newKeySet()
                ).add(connection);

                return;
            }
        }

        if (fields.length == 3
                && "PUB".equals(fields[0])
                && "tpf-lider".equals(fields[1])) {

            leaderReceiver.receive(
                    session.id,
                    session.sessionId,
                    fields[2]);

            return;
        }

        reject(connection,
                "operacao ou topico nao autorizado");
    }


    // VALIDACAO DE IDENTIFICADORES

    private static boolean validId(String id) {

        return id != null
                && id.matches("[A-Za-z0-9_-]{1,64}");
    }


    // PING/PONG WebSocket: nao altera o protocolo textual HB.
    void sondarRtt(long timeoutNanos) {
        timeoutPingNanos = timeoutNanos;
        for (var entrada : activeSessions.entrySet()) {
            WebSocket connection = entrada.getValue();
            Session session = sessions.get(connection);
            if (session == null || session.phase != Phase.AUTENTICADA
                    || activeSessions.get(entrada.getKey()) != connection || !connection.isOpen()) continue;
            long id = idsPing.incrementAndGet();
            if (!session.latencia.iniciar(id, System.nanoTime(), timeoutNanos)) continue;
            try {
                PingFrame ping = new PingFrame();
                ping.setPayload(ByteBuffer.allocate(Long.BYTES).putLong(id).flip());
                connection.sendFrame(ping);
            } catch (RuntimeException error) {
                session.latencia.falhou(id);
            }
        }
    }

    @Override
    public void onWebsocketPong(WebSocket connection, Framedata frame) {
        super.onWebsocketPong(connection, frame);
        Session session = sessions.get(connection);
        if (session == null || session.phase != Phase.AUTENTICADA
                || activeSessions.get(session.id) != connection) return;
        ByteBuffer payload = frame.getPayloadData().duplicate();
        if (payload.remaining() != Long.BYTES) return;
        session.latencia.pong(payload.getLong(), System.nanoTime(), timeoutPingNanos);
    }

    OptionalLong rttReplica(String id, long sessao, long validadeNanos) {
        WebSocket connection = activeSessions.get(id);
        if (connection == null || !connection.isOpen()) return OptionalLong.empty();
        Session session = sessions.get(connection);
        if (session == null || session.phase != Phase.AUTENTICADA
                || session.sessionId != sessao || activeSessions.get(id) != connection)
            return OptionalLong.empty();
        return session.latencia.rtt(System.nanoTime(), timeoutPingNanos, validadeNanos);
    }

    // SESSOES DISPONIVEIS PARA INVENTARIO

    public Map<String, Long> sessoesInventario(
            String topic) {

        synchronized (sessionLock) {

            Map<String, Long> resultado = new HashMap<>();

            for (var entrada : activeSessions.entrySet()) {

                WebSocket connection = entrada.getValue();

                Session session = sessions.get(connection);

                if (session != null
                        && session.phase == Phase.AUTENTICADA
                        && connection.isOpen()
                        && subscriptions
                        .getOrDefault(topic, Set.of())
                        .contains(connection)) {

                    resultado.put(
                            entrada.getKey(),
                            session.sessionId);
                }
            }

            return Map.copyOf(resultado);
        }
    }


    // PUBLICACAO DE PEDIDOS DE INVENTARIO

    public boolean publicarInventario(
            String topic,
            String payload,
            String replicaId,
            long sessionId) {

        try {
            WebSocket connection;

            synchronized (sessionLock) {

                connection = activeSessions.get(replicaId);

                if (connection == null || !connection.isOpen()) {
                    return false;
                }

                Session session = sessions.get(connection);

                if (session == null
                        || session.phase != Phase.AUTENTICADA
                        || session.sessionId != sessionId
                        || !subscriptions
                        .getOrDefault(topic, Set.of())
                        .contains(connection)) {

                    return false;
                }
            }

            connection.send(
                    "MSG;" + topic + ";" + payload);

            return true;

        } catch (RuntimeException error) {

            return false;
        }
    }


    // PUBLICACAO NORMAL

    public void publish(String topic, String payload) {

        for (WebSocket connection :
                subscriptions.getOrDefault(topic, Set.of())) {

            if (connection.isOpen()) {

                connection.send(
                        "MSG;" + topic + ";" + payload);
            }
        }
    }


    // DESLIGAR REPLICA

    public void disconnect(String id) {

        sessions.forEach((connection, session) -> {

            if (id.equals(session.id)) {

                connection.close(
                        1000, "replica revogada");
            }
        });
    }
}