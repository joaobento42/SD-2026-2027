package tpf;

import org.java_websocket.WebSocket;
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
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/** Authenticated, narrowly-authorized pub/sub WebSocket hub. */
public final class PubSubHub extends WebSocketServer {
    private enum Phase {
        NOVA, DESAFIADA, AUTENTICADA
    }

    private static final class Session {
        Phase phase = Phase.NOVA;
        String id;
        String token;
        String nonce;
        PublicKey offeredKey;
    }

    private final ReplicaRegistry registry;
    private final Map<WebSocket, Session> sessions = new ConcurrentHashMap<>();
    private final Map<String, Set<WebSocket>> subscriptions = new ConcurrentHashMap<>();
    private final BiConsumer<String, String> leaderReceiver;
    private final SecureRandom random = new SecureRandom();

    public PubSubHub(int port, ReplicaRegistry registry, BiConsumer<String, String> leaderReceiver) {
        super(new InetSocketAddress(port));
        this.registry = registry;
        this.leaderReceiver = leaderReceiver;
    }

    @Override
    public void onOpen(WebSocket connection, ClientHandshake handshake) {
        sessions.put(connection, new Session());
    }

    @Override
    public void onClose(WebSocket connection, int code, String reason, boolean remote) {
        sessions.remove(connection);
        subscriptions.values().forEach(subscribers -> subscribers.remove(connection));
    }

    @Override
    public void onError(WebSocket connection, Exception error) {
        System.err.println("Hub: " + error.getMessage());
    }

    @Override
    public void onStart() {
        System.out.println("PubSubHub em " + getAddress());
    }

    private void reject(WebSocket connection, String reason) {
        System.err.println("ERRO protocolo: " + reason);
        connection.close(1008, reason);
    }

    @Override
    public void onMessage(WebSocket connection, String message) {
        try {
            Session session = sessions.get(connection);
            if (session == null) {
                reject(connection, "sessão inexistente");
                return;
            }
            if (session.phase == Phase.NOVA)
                receiveHello(connection, session, message);
            else if (session.phase == Phase.DESAFIADA)
                receiveProof(connection, session, message);
            else
                receiveAuthenticated(connection, session, message);
        } catch (Exception error) {
            reject(connection, "mensagem inválida");
        }
    }

    private void receiveHello(WebSocket connection, Session session, String message) throws Exception {
        String[] fields = message.split(";", -1);
        if (!"OLA".equals(fields[0]) || (fields.length != 2 && fields.length != 4) || !validId(fields[1])) {
            reject(connection, "OLA inválido");
            return;
        }
        session.id = fields[1];
        PublicKey registeredKey = registry.knownKey(session.id);
        if (registeredKey != null) {
            if (fields.length != 2) {
                reject(connection, "OLA de réplica já registada contém chave/token");
                return;
            }
            session.offeredKey = registeredKey;
        } else {
            if (fields.length != 4 || fields[2].isBlank() || fields[3].isBlank()) {
                reject(connection, "registo sem chave ou token");
                return;
            }
            session.offeredKey = KeyFactory.getInstance("Ed25519")
                    .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(fields[2])));
            session.token = fields[3];
        }
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        session.nonce = Base64.getEncoder().encodeToString(nonce);
        session.phase = Phase.DESAFIADA;
        connection.send("DESAFIO;" + session.nonce);
    }

    private void receiveProof(WebSocket connection, Session session, String message) throws Exception {
        String[] fields = message.split(";", -1);
        if (fields.length != 3 || !"PROVA".equals(fields[0]) || !session.id.equals(fields[1])) {
            reject(connection, "PROVA inválida");
            return;
        }
        Signature signature = Signature.getInstance("Ed25519");
        signature.initVerify(session.offeredKey);
        signature.update(("tpf-registo|" + session.id + "|" + session.nonce).getBytes(StandardCharsets.UTF_8));
        if (!signature.verify(Base64.getDecoder().decode(fields[2]))) {
            reject(connection, "prova criptográfica inválida");
            return;
        }
        PublicKey registeredKey = registry.knownKey(session.id);
        if (registeredKey == null) {
            if (!registry.register(session.id, session.offeredKey, session.token)) {
                reject(connection, "token inválido, expirado ou já usado");
                return;
            }
        } else if (!MessageDigest.isEqual(registeredKey.getEncoded(), session.offeredKey.getEncoded())) {
            // Protege a corrida entre dois primeiros registos do mesmo ID.
            reject(connection, "chave da réplica não corresponde ao ID registado");
            return;
        }
        closePreviousSessions(session.id, connection);
        session.phase = Phase.AUTENTICADA;
        connection.send("OK");
    }

    private void receiveAuthenticated(WebSocket connection, Session session, String message) {
        String[] fields = message.split(";", 3);
        if (fields.length == 2 && "SUB".equals(fields[0])
                && (fields[1].equals("tpf-r-" + session.id) || fields[1].equals("tpf-ctl"))) {
            subscriptions.computeIfAbsent(fields[1], ignored -> ConcurrentHashMap.newKeySet()).add(connection);
            return;
        }
        if (fields.length == 3 && "PUB".equals(fields[0]) && "tpf-lider".equals(fields[1])) {
            leaderReceiver.accept(session.id, fields[2]);
            return;
        }
        reject(connection, "operação ou tópico não autorizado");
    }

    private void closePreviousSessions(String id, WebSocket current) {
        sessions.forEach((connection, session) -> {
            if (connection != current && session.phase == Phase.AUTENTICADA && id.equals(session.id))
                connection.close(1000, "substituída por nova ligação");
        });
    }

    private static boolean validId(String id) {
        return id != null && id.matches("[A-Za-z0-9_-]{1,64}");
    }

    public void publish(String topic, String payload) {
        for (WebSocket connection : subscriptions.getOrDefault(topic, Set.of()))
            if (connection.isOpen())
                connection.send("MSG;" + topic + ";" + payload);
    }

    public void disconnect(String id) {
        sessions.forEach((connection, session) -> {
            if (id.equals(session.id))
                connection.close(1000, "réplica revogada");
        });
    }
}
