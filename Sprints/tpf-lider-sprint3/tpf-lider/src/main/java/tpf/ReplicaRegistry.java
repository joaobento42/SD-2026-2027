package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Persistent identities, one-use enrolment tokens and live capacity state. */
public final class ReplicaRegistry {
    public enum State {
        VIVA, SUSPEITA, MORTA
    }

    public static final class Replica {
        final String id;
        final PublicKey key;
        long quota, used, reserved, lastHeartbeat;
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
            return copy;
        }
    }

    private record Token(long expires) {
    }

    private final Path file;
    private final Map<String, Replica> replicas = new ConcurrentHashMap<>();
    private final Map<String, Token> tokens = new HashMap<>();

    public ReplicaRegistry(Path base) throws IOException {
        file = base.resolve("replicas.txt");
        load();
    }

    private synchronized void load() throws IOException {
        if (!Files.exists(file))
            return;
        for (String l : Files.readAllLines(file, StandardCharsets.UTF_8))
            if (!l.isBlank()) {
                String[] p = l.split(";", 2);
                try {
                    replicas.put(p[0], new Replica(p[0], KeyFactory.getInstance("Ed25519")
                            .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(p[1])))));
                } catch (GeneralSecurityException e) {
                    throw new IOException("replicas.txt invalido", e);
                }
            }
    }

    private synchronized void persist() throws IOException {
        StringBuilder s = new StringBuilder();
        for (Replica r : replicas.values())
            s.append(r.id).append(';').append(Base64.getEncoder().encodeToString(r.key.getEncoded())).append('\n');
        AtomicFiles.write(file, s.toString());
    }

    public synchronized String newToken(long validMs) {
        if (validMs <= 0)
            throw new IllegalArgumentException("validade do token inválida");
        long now = System.currentTimeMillis();
        tokens.entrySet().removeIf(e -> e.getValue().expires < now);
        byte[] b = new byte[32];
        new SecureRandom().nextBytes(b);
        String t = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        tokens.put(t, new Token(now + validMs));
        return t;
    }

    public synchronized PublicKey knownKey(String id) {
        Replica r = replicas.get(id);
        return r == null ? null : r.key;
    }

    public synchronized boolean register(String id, PublicKey key, String token) throws IOException {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}") || key == null || token == null)
            return false;
        Token t = tokens.get(token);
        if (t == null || t.expires < System.currentTimeMillis() || replicas.containsKey(id))
            return false;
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

    public synchronized boolean remove(String id) throws IOException {
        boolean present = replicas.remove(id) != null;
        if (present)
            persist();
        return present;
    }

    public synchronized void heartbeat(String id, long used, long quota) {
        Replica r = replicas.get(id);
        if (r != null) {
            r.used = Math.max(0, used);
            r.quota = Math.max(0, quota);
            r.lastHeartbeat = System.currentTimeMillis();
            r.state = State.VIVA;
        }
    }

    public synchronized List<String> reserve(String chunk, long size, int count, Set<String> exclude, Settings s) {
        return replicas.values().stream()
                .filter(r -> r.state != State.MORTA && !exclude.contains(r.id) && r.free() >= size + s.marginBytes())
                .sorted((a, b) -> Double.compare(score(chunk, b, s.alfa()), score(chunk, a, s.alfa()))).limit(count)
                .map(r -> {
                    r.reserved += size;
                    return r.id;
                }).toList();
    }

    private static double score(String chunk, Replica r, double alfa) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-256")
                    .digest((chunk + "|" + r.id).getBytes(StandardCharsets.UTF_8));
            long v = 0;
            for (int i = 0; i < 6; i++)
                v = (v << 8) | (h[i] & 255L);
            v = (v << 5) | ((h[6] & 255) >> 3);
            double u = (v + .5) / 9007199254740992d;
            return Math.pow(Math.max(1, r.free()), alfa) / -Math.log(u);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    public synchronized void confirmed(String id, long size) {
        Replica r = replicas.get(id);
        if (r != null) {
            r.reserved = Math.max(0, r.reserved - size);
            r.used += size;
        }
    }

    public synchronized void release(String id, long size) {
        Replica r = replicas.get(id);
        if (r != null)
            r.reserved = Math.max(0, r.reserved - size);
    }

    public synchronized List<Replica> snapshot() {
        return replicas.values().stream().map(Replica::copy).toList();
    }

    public synchronized List<String> refreshStates(Settings s) {
        List<String> changes = new ArrayList<>();
        long now = System.currentTimeMillis();
        for (Replica r : replicas.values()) {
            State n = now - r.lastHeartbeat > s.mortaMs() ? State.MORTA
                    : now - r.lastHeartbeat > s.suspeitaMs() ? State.SUSPEITA : r.state;
            if (n != r.state) {
                changes.add("ESTADO " + r.id + " " + r.state + " -> " + n);
                r.state = n;
            }
        }
        return changes;
    }
}
