package tpf.replica;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Standalone replica process. Usage: ReplicaService <id> <url> <quotaBytes> [token]. */
public final class ReplicaService implements AutoCloseable {
    private final String id;
    private final String token;
    private final URI hubUrl;
    private final long quota;
    private final Path base;
    private final Path chunks;
    private final Path enrollment;
    private final KeyPair keys;
    private final ReplicaSettings settings = new ReplicaSettings();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private volatile Client client;
    private volatile ScheduledFuture<?> heartbeats;
    private volatile long backoff;
    private volatile boolean closing;
    private volatile boolean enrolled;

    public ReplicaService(String id, URI hubUrl, long quota, String token) throws Exception {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}"))
            throw new IllegalArgumentException("ID inválido");
        if (quota < 1)
            throw new IllegalArgumentException("quotaBytes tem de ser positivo");
        this.id = id;
        this.hubUrl = hubUrl;
        this.quota = quota;
        this.token = token;
        base = Path.of(System.getProperty("tpf.replicaBaseDir", "."), "dados-replica-" + id);
        chunks = base.resolve("chunks");
        enrollment = base.resolve("registered");
        Files.createDirectories(chunks);
        enrolled = Files.exists(enrollment);
        keys = loadOrCreateKeys();
        backoff = settings.backoffMinMs;
    }

    private KeyPair loadOrCreateKeys() throws Exception {
        Path privateFile = base.resolve("private.key");
        Path publicFile = base.resolve("public.key");
        KeyFactory factory = KeyFactory.getInstance("Ed25519");
        if (Files.exists(privateFile) || Files.exists(publicFile)) {
            if (!Files.exists(privateFile) || !Files.exists(publicFile))
                throw new IOException("Par de chaves incompleto");
            return new KeyPair(factory.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(publicFile))),
                    factory.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privateFile))));
        }
        KeyPair pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Path stagedPrivate = base.resolve("private.key.new");
        Path stagedPublic = base.resolve("public.key.new");
        AtomicFiles.write(stagedPrivate, pair.getPrivate().getEncoded());
        AtomicFiles.write(stagedPublic, pair.getPublic().getEncoded());
        protectPrivateKey(stagedPrivate);
        AtomicFiles.move(stagedPrivate, privateFile);
        AtomicFiles.move(stagedPublic, publicFile);
        return pair;
    }

    private static void protectPrivateKey(Path file) throws IOException {
        if (file.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
            return;
        }
        AclFileAttributeView view = Files.getFileAttributeView(file, AclFileAttributeView.class);
        if (view != null) {
            AclEntry ownerOnly = AclEntry.newBuilder().setType(AclEntryType.ALLOW).setPrincipal(Files.getOwner(file))
                    .setPermissions(EnumSet.allOf(AclEntryPermission.class)).build();
            view.setAcl(List.of(ownerOnly));
        }
    }

    private synchronized void event(String text) {
        try {
            Files.writeString(base.resolve("eventos-" + id + ".txt"), Instant.now() + ";" + text + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ignored) {
        }
    }

    public void start() {
        connect();
    }

    private void connect() {
        if (!closing) {
            client = new Client(hubUrl);
            client.connect();
        }
    }

    private void send(String message) {
        Client active = client;
        if (active != null && active.isOpen())
            active.send(message);
    }

    private long used() {
        try (var files = Files.list(chunks)) {
            return files.filter(this::validBin).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException error) {
                    return 0;
                }
            }).sum();
        } catch (IOException error) {
            return 0;
        }
    }

    private boolean validBin(Path bin) {
        try {
            String name = bin.getFileName().toString();
            if (!name.matches("[0-9a-f]{64}\\.bin"))
                return false;
            Path header = chunks.resolve(name.substring(0, name.length() - 4) + ".hdr");
            return Files.isRegularFile(header) && sha256(Files.readAllBytes(bin)).equals(name.substring(0, 64));
        } catch (Exception error) {
            return false;
        }
    }

    private void heartbeat() {
        send("PUB;tpf-lider;HB;" + id + ";" + used() + ";" + quota);
    }

    private void inventory() {
        try (var files = Files.list(chunks)) {
            String ids = files.filter(this::validBin).map(path -> path.getFileName().toString().replace(".bin", ""))
                    .reduce((a, b) -> a + "," + b).orElse("");
            send("PUB;tpf-lider;INVENTARIO;" + id + ";" + ids);
        } catch (IOException error) {
            event("ERRO inventario");
        }
    }

    private synchronized void store(String[] fields) {
        try {
            if (fields.length != 4 || !fields[1].matches("[0-9a-f]{64}"))
                throw new IOException("STORE inválido");
            String chunkId = fields[1];
            String header = new String(Base64.getDecoder().decode(fields[2]), StandardCharsets.UTF_8);
            validateHeader(header);
            byte[] encrypted = Base64.getDecoder().decode(fields[3]);
            String hash = sha256(encrypted);
            if (!chunkId.equals(hash))
                throw new IOException("hash inválido");
            Path bin = chunks.resolve(chunkId + ".bin");
            Path hdr = chunks.resolve(chunkId + ".hdr");
            if (Files.exists(bin) || Files.exists(hdr)) {
                if (!validBin(bin))
                    throw new IOException("cópia existente incompleta ou inválida");
            } else {
                if (used() + encrypted.length > quota) {
                    event("QUOTA " + chunkId);
                    return;
                }
                Path staging = Files.createTempDirectory(chunks, ".store-");
                try {
                    AtomicFiles.write(staging.resolve("chunk.bin"), encrypted);
                    AtomicFiles.write(staging.resolve("chunk.hdr"), header.getBytes(StandardCharsets.UTF_8));
                    AtomicFiles.move(staging.resolve("chunk.hdr"), hdr);
                    AtomicFiles.move(staging.resolve("chunk.bin"), bin);
                } finally {
                    Files.deleteIfExists(staging);
                }
            }
            event("STORE " + chunkId);
            send("PUB;tpf-lider;ACK;" + id + ";" + chunkId + ";" + hash);
        } catch (Exception error) {
            event("ERRO STORE " + error.getMessage());
        }
    }

    private static void validateHeader(String header) throws IOException {
        try {
            String[] fields = header.split(";", -1);
            if (fields.length != 3 || Integer.parseInt(fields[0]) < 1
                    || Base64.getDecoder().decode(fields[1]).length != 32
                    || Base64.getDecoder().decode(fields[2]).length != 12)
                throw new IOException("hdr inválido");
        } catch (IllegalArgumentException error) {
            throw new IOException("hdr inválido", error);
        }
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private final class Client extends WebSocketClient {
        Client(URI url) {
            super(url);
        }

        @Override
        public void onOpen(ServerHandshake handshake) {
            event("LIGADO");
            backoff = settings.backoffMinMs;
            String hello = enrolled || token == null || token.isBlank() ? "OLA;" + id
                    : "OLA;" + id + ";" + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()) + ";"
                            + token;
            send(hello);
        }

        @Override
        public void onMessage(String message) {
            try {
                String[] fields = message.split(";", 3);
                if ("DESAFIO".equals(fields[0]) && fields.length == 2) {
                    Signature signature = Signature.getInstance("Ed25519");
                    signature.initSign(keys.getPrivate());
                    signature.update(("tpf-registo|" + id + "|" + fields[1]).getBytes(StandardCharsets.UTF_8));
                    send("PROVA;" + id + ";" + Base64.getEncoder().encodeToString(signature.sign()));
                } else if ("OK".equals(fields[0])) {
                    if (!enrolled) {
                        AtomicFiles.write(enrollment, new byte[0]);
                        enrolled = true;
                    }
                    send("SUB;tpf-r-" + id);
                    send("SUB;tpf-ctl");
                    heartbeat();
                    inventory();
                    if (heartbeats != null)
                        heartbeats.cancel(false);
                    heartbeats = scheduler.scheduleAtFixedRate(ReplicaService.this::heartbeat, settings.heartbeatMs,
                            settings.heartbeatMs, TimeUnit.MILLISECONDS);
                } else if ("MSG".equals(fields[0]) && fields.length == 3) {
                    String[] command = fields[2].split(";", 4);
                    if ("STORE".equals(command[0]))
                        store(command);
                }
            } catch (Exception error) {
                event("ERRO " + error.getMessage());
            }
        }

        @Override
        public void onClose(int code, String reason, boolean remote) {
            event("DESLIGADO");
            if (heartbeats != null)
                heartbeats.cancel(false);
            if (!closing) {
                long delay = backoff;
                backoff = Math.min(settings.backoffMaxMs, Math.max(settings.backoffMinMs, backoff * 2));
                event("RELIGAR " + delay);
                scheduler.schedule(ReplicaService.this::connect, delay, TimeUnit.MILLISECONDS);
            }
        }

        @Override
        public void onError(Exception error) {
            event("ERRO " + error.getMessage());
        }
    }

    @Override
    public void close() {
        closing = true;
        scheduler.shutdownNow();
        if (client != null)
            client.close();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            return;
        }
        ReplicaService service = new ReplicaService(args[0], URI.create(args[1]), Long.parseLong(args[2]),
                args.length == 4 ? args[3] : null);
        service.start();
        Runtime.getRuntime().addShutdownHook(new Thread(service::close));
    }
}
