package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public final class ReplicaRegistry {

    public enum State {
        VIVA, SUSPEITA, MORTA
    }

    // ESTADO DAS REPLICAS

    public static final class Replica {

        final String id;
        final PublicKey key;

        long quota, used, reserved, lastHeartbeat;

        long sessionId = -1;
        long hb = -1;

        int nChunks;
        long versaoManifesto;

        boolean inventarioEspontaneoAceite;
        boolean jaEsteveViva;
        boolean regressoPendente;

        State state = State.MORTA;

        Replica(String id, PublicKey key) {
            this.id = id;
            this.key = key;
        }

        long free() {
            return quota - used - reserved;
        }

        Replica copy() {
            Replica copy = new Replica(id, key);

            copy.quota = quota;
            copy.used = used;
            copy.reserved = reserved;
            copy.lastHeartbeat = lastHeartbeat;
            copy.state = state;

            copy.sessionId = sessionId;
            copy.hb = hb;
            copy.nChunks = nChunks;
            copy.versaoManifesto = versaoManifesto;

            copy.inventarioEspontaneoAceite =
                    inventarioEspontaneoAceite;

            copy.jaEsteveViva = jaEsteveViva;
            copy.regressoPendente = regressoPendente;

            return copy;
        }
    }


    // RECORDS AUXILIARES

    private record Token(long expires) {
    }

    private record InventarioKey(
            String pedido,
            String replicaId) {
    }

    private record InventarioPendente(
            long sessionId,
            long expiraEm) {
    }

    public record PossePendente(
            String replicaId,
            long sessionId,
            String chunkId,
            String hashEsperado,
            long expiraEm,
            long geracao) {
    }

    public enum ResultadoPosse {
        CORRETA,
        INCORRETA,
        TIMEOUT
    }

    public record ConclusaoPosse(
            String pedido,
            PossePendente pendente,
            ResultadoPosse resultado) {
    }


    // ATRIBUTOS

    private final Path file;

    private final Map<String, Replica> replicas =
            new ConcurrentHashMap<>();

    private final Map<String, Token> tokens =
            new HashMap<>();

    private final Map<InventarioKey, InventarioPendente>
            pedidosInventario = new HashMap<>();

    private final Map<String, PossePendente> pedidosPosse =
            new HashMap<>();


    // CONSTRUTOR

    public ReplicaRegistry(Path base) throws IOException {
        file = base.resolve("replicas.txt");
        load();
    }


    // PERSISTENCIA

    private synchronized void load() throws IOException {

        if (!Files.exists(file))
            return;

        for (String l : Files.readAllLines(
                file, StandardCharsets.UTF_8)) {

            if (!l.isBlank()) {

                String[] p = l.split(";", 2);

                try {

                    replicas.put(
                            p[0],
                            new Replica(
                                    p[0],
                                    KeyFactory.getInstance("Ed25519")
                                            .generatePublic(
                                                    new X509EncodedKeySpec(
                                                            Base64.getDecoder()
                                                                    .decode(p[1])))));

                } catch (GeneralSecurityException e) {

                    throw new IOException(
                            "replicas.txt invalido", e);
                }
            }
        }
    }

    private synchronized void persist() throws IOException {

        StringBuilder s = new StringBuilder();

        for (Replica r : replicas.values()) {

            s.append(r.id)
                    .append(';')
                    .append(Base64.getEncoder()
                            .encodeToString(r.key.getEncoded()))
                    .append('\n');
        }

        AtomicFiles.write(file, s.toString());
    }


    // AUTENTICACAO E REGISTO

    public synchronized String newToken(long validMs) {

        if (validMs <= 0)
            throw new IllegalArgumentException(
                    "validade do token inválida");

        long now = System.currentTimeMillis();

        tokens.entrySet().removeIf(
                e -> e.getValue().expires < now);

        byte[] b = new byte[32];

        new SecureRandom().nextBytes(b);

        String t = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(b);

        tokens.put(t, new Token(now + validMs));

        return t;
    }

    public synchronized PublicKey knownKey(String id) {

        Replica r = replicas.get(id);

        return r == null ? null : r.key;
    }

    public synchronized boolean register(
            String id,
            PublicKey key,
            String token) throws IOException {

        if (id == null
                || !id.matches("[A-Za-z0-9_-]{1,64}")
                || key == null
                || token == null) {

            return false;
        }

        Token t = tokens.get(token);

        if (t == null
                || t.expires < System.currentTimeMillis()
                || replicas.containsKey(id)) {

            return false;
        }

        Replica added = new Replica(id, key);

        replicas.put(id, added);

        try {

            persist();

            tokens.remove(token);

            return true;

        } catch (IOException e) {

            replicas.remove(id, added);

            throw e;
        }
    }

    public synchronized boolean remove(
            String id) throws IOException {

        boolean present = replicas.remove(id) != null;

        if (present) {

            pedidosInventario.keySet().removeIf(
                    chave -> chave.replicaId().equals(id));

            pedidosPosse.entrySet().removeIf(
                    entrada -> entrada.getValue()
                            .replicaId().equals(id));

            persist();
        }

        return present;
    }


    // GESTAO DE SESSOES

    public synchronized void novaSessao(
            String replicaId, long sessionId) {

        Replica r = replicas.get(replicaId);

        if (r == null || sessionId <= 0) {

            throw new IllegalArgumentException(
                    "Sessao invalida");
        }

        r.sessionId = sessionId;
        r.hb = -1;
        r.inventarioEspontaneoAceite = false;

        // Eliminar pedidos de inventario antigos.

        pedidosInventario.keySet().removeIf(
                chave -> chave.replicaId().equals(replicaId));

        // Eliminar pedidos POSSE antigos.

        pedidosPosse.entrySet().removeIf(
                entrada -> entrada.getValue()
                        .replicaId().equals(replicaId));
    }

    public synchronized void terminarSessao(
            String replicaId, long sessionId) {

        Replica r = replicas.get(replicaId);

        if (r != null && r.sessionId == sessionId) {

            r.sessionId = -1;

            pedidosInventario.keySet().removeIf(
                    chave -> chave.replicaId().equals(replicaId));
        }
    }

    public synchronized boolean sessaoAtiva(
            String replicaId, long sessionId) {

        Replica r = replicas.get(replicaId);

        return r != null
                && sessionId > 0
                && r.sessionId == sessionId;
    }


    // HEARTBEAT

    public synchronized boolean heartbeat(
            String replicaId,
            long sessionId,
            long hb,
            long quota,
            long usados,
            int nChunks,
            long versaoManifesto) {

        Replica r = replicas.get(replicaId);

        if (r == null
                || sessionId <= 0
                || r.sessionId != sessionId
                || hb < 0
                || hb <= r.hb
                || quota <= 0
                || usados < 0
                || usados > quota
                || nChunks < 0
                || versaoManifesto < 0) {

            return false;
        }

        r.hb = hb;
        r.quota = quota;
        r.used = usados;
        r.nChunks = nChunks;
        r.versaoManifesto = versaoManifesto;

        r.lastHeartbeat = System.currentTimeMillis();

        r.state = State.VIVA;
        r.jaEsteveViva = true;

        return true;
    }


    // REGRESSO

    public synchronized boolean consumirRegresso(
            String replicaId, long sessionId) {

        Replica r = replicas.get(replicaId);

        if (r == null
                || sessionId <= 0
                || r.sessionId != sessionId
                || r.state != State.VIVA
                || !r.regressoPendente) {

            return false;
        }

        r.regressoPendente = false;

        return true;
    }


    // PEDIDOS DE INVENTARIO

    public synchronized Map<String, Long> prepararInventario(
            String pedido,
            Map<String, Long> destinos,
            long agora,
            long prazoNanos) {

        if (pedido == null
                || pedido.isBlank()
                || pedido.contains(";")
                || pedido.equals("ESPONTANEO")
                || prazoNanos <= 0) {

            throw new IllegalArgumentException(
                    "Pedido de inventario invalido");
        }

        limparInventariosExpirados(agora);

        Map<String, Long> aceites = new HashMap<>();

        for (var entrada : destinos.entrySet()) {

            String id = entrada.getKey();

            long sessionId = entrada.getValue();

            Replica r = replicas.get(id);

            if (r == null
                    || sessionId <= 0
                    || r.sessionId != sessionId) {

                continue;
            }

            InventarioKey chave =
                    new InventarioKey(pedido, id);

            if (pedidosInventario.containsKey(chave)) {
                continue;
            }

            pedidosInventario.put(
                    chave,
                    new InventarioPendente(
                            sessionId,
                            agora + prazoNanos));

            aceites.put(id, sessionId);
        }

        return Map.copyOf(aceites);
    }


    // ACEITAR INVENTARIOS

    public synchronized boolean aceitarInventario(
            String replicaId,
            long sessionId,
            String pedido,
            long agora) {

        Replica r = replicas.get(replicaId);

        if (r == null
                || sessionId <= 0
                || r.sessionId != sessionId) {

            return false;
        }

        if ("ESPONTANEO".equals(pedido)) {

            if (r.inventarioEspontaneoAceite) {
                return false;
            }

            r.inventarioEspontaneoAceite = true;

            return true;
        }

        InventarioKey chave =
                new InventarioKey(pedido, replicaId);

        InventarioPendente pendente =
                pedidosInventario.get(chave);

        if (pendente == null
                || pendente.sessionId() != sessionId) {

            return false;
        }

        if (agora - pendente.expiraEm() >= 0) {

            pedidosInventario.remove(chave);

            return false;
        }

        pedidosInventario.remove(chave);

        return true;
    }


    // CANCELAMENTO E EXPIRACAO DE INVENTARIOS

    public synchronized void cancelarInventario(
            String pedido,
            String replicaId,
            long sessionId) {

        InventarioKey chave =
                new InventarioKey(pedido, replicaId);

        InventarioPendente pendente =
                pedidosInventario.get(chave);

        if (pendente != null
                && pendente.sessionId() == sessionId) {

            pedidosInventario.remove(chave);
        }
    }

    // Invalida inventarios emitidos antes de uma alteracao de associacao.
    synchronized void invalidarInventarios(String replicaId, long sessionId) {
        Replica r = replicas.get(replicaId);
        if (r == null || r.sessionId != sessionId) return;
        pedidosInventario.entrySet().removeIf(e ->
                e.getKey().replicaId().equals(replicaId)
                        && e.getValue().sessionId() == sessionId);
    }

    synchronized void fecharInventarioEspontaneo(String replicaId, long sessionId) {
        Replica r = replicas.get(replicaId);
        if (r != null && r.sessionId == sessionId) r.inventarioEspontaneoAceite = true;
    }

    private synchronized void limparInventariosExpirados(
            long agora) {

        pedidosInventario.entrySet().removeIf(
                entrada -> agora
                        - entrada.getValue().expiraEm() >= 0);
    }


    // REGISTAR POSSE - COMPATIBILIDADE COM TESTES ANTERIORES

    synchronized boolean registarPosse(
            String pedido,
            String replicaId,
            long sessionId,
            String chunkId,
            String hashEsperado,
            long agora,
            long prazoNanos) {

        return registarPosse(
                pedido,
                replicaId,
                sessionId,
                chunkId,
                hashEsperado,
                agora,
                prazoNanos,
                0);
    }


    // REGISTAR POSSE COM GERACAO DA COPIA

    public synchronized boolean registarPosse(
            String pedido,
            String replicaId,
            long sessionId,
            String chunkId,
            String hashEsperado,
            long agora,
            long prazoNanos,
            long geracao) {

        if (pedido == null
                || pedido.isBlank()
                || pedido.contains(";")
                || replicaId == null
                || chunkId == null
                || !chunkId.matches("[a-f0-9]{64}")
                || hashEsperado == null
                || !hashEsperado.matches("[a-f0-9]{64}")
                || prazoNanos <= 0
                || geracao < 0) {

            throw new IllegalArgumentException(
                    "Pedido POSSE invalido");
        }

        Replica r = replicas.get(replicaId);

        if (r == null
                || sessionId <= 0
                || r.sessionId != sessionId) {

            return false;
        }

        PossePendente pendente = new PossePendente(
                replicaId,
                sessionId,
                chunkId,
                hashEsperado,
                agora + prazoNanos,
                geracao);

        return pedidosPosse.putIfAbsent(
                pedido, pendente) == null;
    }


    // CONCLUIR POSSE ATRAVES DE UMA RESPOSTA

    public synchronized Optional<ConclusaoPosse> concluirPosse(
            String pedido,
            String replicaId,
            long sessionId,
            String hashRecebido) {

        return concluirPosse(
                pedido,
                replicaId,
                sessionId,
                hashRecebido,
                System.nanoTime());
    }

    synchronized Optional<ConclusaoPosse> concluirPosse(
            String pedido,
            String replicaId,
            long sessionId,
            String hashRecebido,
            long agora) {

        if (pedido == null
                || replicaId == null
                || hashRecebido == null
                || !hashRecebido.matches("[a-f0-9]{64}")) {

            return Optional.empty();
        }

        PossePendente pendente = pedidosPosse.get(pedido);

        if (pendente == null) {
            return Optional.empty();
        }

        Replica r = replicas.get(replicaId);

        if (r == null
                || sessionId <= 0
                || r.sessionId != sessionId
                || !pendente.replicaId().equals(replicaId)
                || pendente.sessionId() != sessionId) {

            return Optional.empty();
        }

        // Uma resposta expirada nao pode concluir o pedido.

        if (agora - pendente.expiraEm() >= 0) {
            return Optional.empty();
        }

        ResultadoPosse resultado =
                pendente.hashEsperado().equals(hashRecebido)
                        ? ResultadoPosse.CORRETA
                        : ResultadoPosse.INCORRETA;

        // Consumir atomicamente o pedido.

        pedidosPosse.remove(pedido);

        return Optional.of(
                new ConclusaoPosse(
                        pedido, pendente, resultado));
    }


    // CONCLUIR POSSE ATRAVES DE TIMEOUT

    public synchronized Optional<ConclusaoPosse> expirarPosse(
            String pedido) {

        return expirarPosse(
                pedido, System.nanoTime());
    }

    synchronized Optional<ConclusaoPosse> expirarPosse(
            String pedido, long agora) {

        PossePendente pendente = pedidosPosse.get(pedido);

        if (pendente == null
                || agora - pendente.expiraEm() < 0) {

            return Optional.empty();
        }

        Replica r = replicas.get(pendente.replicaId());

        if (r == null
                || r.sessionId != pendente.sessionId()) {

            pedidosPosse.remove(pedido);

            return Optional.empty();
        }

        pedidosPosse.remove(pedido);

        return Optional.of(
                new ConclusaoPosse(
                        pedido,
                        pendente,
                        ResultadoPosse.TIMEOUT));
    }


    // CANCELAR POSSE APOS FALHA DE PUBLICACAO

    public synchronized boolean cancelarPosse(
            String pedido,
            PossePendente pendente) {

        return pedidosPosse.remove(
                pedido, pendente);
    }


    // CONSULTAR PEDIDO POSSE PENDENTE

    // Exclusivamente para o fecho integral do lider, depois de parar o temporizador.
    synchronized void cancelarTodasPosses() {
        pedidosPosse.clear();
    }

    public synchronized Optional<PossePendente> possePendente(
            String pedido) {

        return Optional.ofNullable(
                pedidosPosse.get(pedido));
    }

    public synchronized Optional<String> reservarReparacao(
            String chunk,
            long size,
            Set<String> exclude,
            Map<String, Long> sessoesAtivas,
            Settings s) {

        return replicas.values().stream()

                .filter(r ->
                        r.state == State.VIVA
                                && r.sessionId > 0
                                && Objects.equals(
                                sessoesAtivas.get(r.id),
                                r.sessionId)
                                && !exclude.contains(r.id)
                                && r.free() >= size
                                && r.free() - size >= s.marginBytes())

                .sorted((a, b) ->
                        Double.compare(
                                score(chunk, b, s.alfa()),
                                score(chunk, a, s.alfa())))

                .findFirst()

                .map(r -> {
                    r.reserved += size;
                    return r.id;
                });
    }


    // RESERVA DE ESPACO

    public synchronized List<String> reserve(
            String chunk,
            long size,
            int count,
            Set<String> exclude,
            Settings s) {

        return replicas.values().stream()

                .filter(r ->
                        r.state != State.MORTA
                                && !exclude.contains(r.id)
                                && r.free() >= size + s.marginBytes())

                .sorted((a, b) ->
                        Double.compare(
                                score(chunk, b, s.alfa()),
                                score(chunk, a, s.alfa())))

                .limit(count)

                .map(r -> {

                    if (!FalhasDeliberadas.ativa(1)) r.reserved += size;

                    return r.id;
                })

                .toList();
    }

    private static double score(
            String chunk, Replica r, double alfa) {

        try {

            byte[] h = MessageDigest.getInstance("SHA-256")
                    .digest((chunk + "|" + r.id)
                            .getBytes(StandardCharsets.UTF_8));

            long v = 0;

            for (int i = 0; i < 6; i++)
                v = (v << 8) | (h[i] & 255L);

            v = (v << 5) | ((h[6] & 255) >> 3);

            double u = (v + .5) / 9007199254740992d;

            return Math.pow(
                    Math.max(1, r.free()), alfa)
                    / -Math.log(u);

        } catch (GeneralSecurityException e) {

            throw new IllegalStateException(e);
        }
    }


    // CONFIRMACAO E LIBERTACAO DE ESPACO

    public synchronized void confirmed(
            String id, long size) {

        Replica r = replicas.get(id);

        if (r != null) {

            r.reserved = Math.max(
                    0, r.reserved - size);

            r.used += size;
        }
    }

    public synchronized void release(
            String id, long size) {

        Replica r = replicas.get(id);

        if (r != null) {

            r.reserved = Math.max(
                    0, r.reserved - size);
        }
    }


    // CONSULTA DO ESTADO DAS REPLICAS

    public synchronized List<Replica> snapshot() {

        return replicas.values()
                .stream()
                .map(Replica::copy)
                .toList();
    }


    // DETETOR DE FALHAS

    public synchronized List<String> refreshStates(
            Settings s) {

        return refreshStates(
                s, System.currentTimeMillis());
    }

    synchronized List<String> refreshStates(
            Settings s, long agora) {

        limparInventariosExpirados(System.nanoTime());

        List<String> changes = new ArrayList<>();

        for (Replica r : replicas.values()) {

            State n =
                    agora - r.lastHeartbeat > s.mortaMs()
                            ? State.MORTA
                            : agora - r.lastHeartbeat > s.suspeitaMs()
                            ? State.SUSPEITA
                            : r.state;

            if (n != r.state) {

                if (n == State.MORTA && r.jaEsteveViva) {

                    r.regressoPendente = true;
                }

                changes.add(
                        "ESTADO " + r.id
                                + " " + r.state
                                + " -> " + n);

                r.state = n;
            }
        }

        return changes;
    }
}
