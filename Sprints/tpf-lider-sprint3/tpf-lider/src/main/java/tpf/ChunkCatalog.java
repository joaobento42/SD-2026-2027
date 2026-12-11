package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class ChunkCatalog {

    @FunctionalInterface
    interface MovimentacaoAtomica {

        void mover(Path origem, Path destino)
                throws IOException;
    }

    private static final class Entry {

        final String id;
        final long from;
        final long to;
        final long size;

        final Map<String, Long> replicas =
                new LinkedHashMap<>();

        boolean durable;

        Entry(String id, long from, long to, long size) {

            this.id = id;
            this.from = from;
            this.to = to;
            this.size = size;
        }
    }

    public record Snapshot(
            String id,
            long from,
            long to,
            long size,
            Set<String> replicas,
            boolean durable) {
    }

    private final Path file;

    private final Map<String, Entry> entries =
            new LinkedHashMap<>();

    private final MovimentacaoAtomica movimentacao;

    private long ultimaGeracao = 0;
    private long revisao = 0;


    // CONSTRUTORES

    public ChunkCatalog(Path base) throws IOException {

        this(base, (origem, destino) ->
                Files.move(
                        origem,
                        destino,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING));
    }

    ChunkCatalog(
            Path base,
            MovimentacaoAtomica movimentacao)
            throws IOException {

        this.file = base.resolve("catalogo.txt");

        this.movimentacao =
                Objects.requireNonNull(movimentacao);

        load();
    }


    // CARREGAR CATALOGO

    private void load() throws IOException {

        if (!Files.exists(file)) {
            return;
        }

        List<String> linhas = Files.readAllLines(
                file, StandardCharsets.UTF_8);

        boolean formatoNovo = !linhas.isEmpty()
                && linhas.get(0).startsWith("GERACAO;");

        int primeiraLinha = formatoNovo ? 1 : 0;

        Set<Long> geracoesEncontradas = new HashSet<>();

        try {

            if (formatoNovo) {

                String[] cabecalho =
                        linhas.get(0).split(";", -1);

                if (cabecalho.length != 2) {
                    throw new IllegalArgumentException(
                            "Cabecalho invalido");
                }

                ultimaGeracao =
                        Long.parseLong(cabecalho[1]);

                if (ultimaGeracao < 0) {
                    throw new IllegalArgumentException(
                            "Contador invalido");
                }
            }

            for (int i = primeiraLinha;
                 i < linhas.size();
                 i++) {

                String linha = linhas.get(i);

                if (linha.isBlank()) {
                    continue;
                }

                String[] fields = linha.split(";", -1);

                int quantidadeEsperada =
                        formatoNovo ? 7 : 6;

                if (fields.length != quantidadeEsperada
                        || !fields[0].matches("[0-9a-f]{64}")) {

                    throw new IllegalArgumentException(
                            "Formato invalido");
                }

                Entry entry = new Entry(
                        fields[0],
                        Long.parseLong(fields[1]),
                        Long.parseLong(fields[2]),
                        Long.parseLong(fields[3]));

                if (!"SELADO".equals(fields[5])
                        && !"DURAVEL".equals(fields[5])) {

                    throw new IllegalArgumentException(
                            "Estado do catalogo invalido");
                }

                entry.durable =
                        "DURAVEL".equals(fields[5]);

                String[] ids = fields[4].isEmpty()
                        ? new String[0]
                        : fields[4].split(",", -1);

                String[] geracoes = !formatoNovo
                        || fields[6].isEmpty()
                        ? new String[0]
                        : fields[6].split(",", -1);

                if (formatoNovo
                        && ids.length != geracoes.length) {

                    throw new IllegalArgumentException(
                            "Numero de geracoes invalido");
                }

                for (int j = 0; j < ids.length; j++) {

                    String replica = ids[j];

                    validarReplica(replica);

                    long geracao;

                    if (formatoNovo) {

                        geracao =
                                Long.parseLong(geracoes[j]);

                    } else {

                        geracao = Math.incrementExact(
                                ultimaGeracao);

                        ultimaGeracao = geracao;
                    }

                    if (geracao <= 0
                            || geracao > ultimaGeracao
                            || !geracoesEncontradas.add(geracao)) {

                        throw new IllegalArgumentException(
                                "Geracao invalida ou duplicada");
                    }

                    if (entry.replicas.putIfAbsent(
                            replica, geracao) != null) {

                        throw new IllegalArgumentException(
                                "Replica duplicada");
                    }
                }

                if (entries.putIfAbsent(
                        entry.id, entry) != null) {

                    throw new IllegalArgumentException(
                            "Chunk duplicado");
                }
            }

        } catch (IllegalArgumentException
                 | ArithmeticException error) {

            throw new IOException(
                    "catalogo.txt invalido", error);
        }

        // Migrar atomicamente o formato antigo.

        if (!formatoNovo) {
            save();
        }
    }


    // PERSISTENCIA ATOMICA

    private void save() throws IOException {
        long proximaRevisao = Math.incrementExact(revisao);

        StringBuilder text = new StringBuilder();

        text.append("GERACAO;")
                .append(ultimaGeracao)
                .append('\n');

        for (Entry entry : entries.values()) {

            StringJoiner replicas =
                    new StringJoiner(",");

            StringJoiner geracoes =
                    new StringJoiner(",");

            for (var associacao :
                    entry.replicas.entrySet()) {

                replicas.add(associacao.getKey());

                geracoes.add(Long.toString(
                        associacao.getValue()));
            }

            text.append(entry.id).append(';')
                    .append(entry.from).append(';')
                    .append(entry.to).append(';')
                    .append(entry.size).append(';')
                    .append(replicas).append(';')
                    .append(entry.durable
                            ? "DURAVEL" : "SELADO")
                    .append(';')
                    .append(geracoes)
                    .append('\n');
        }

        Path temporario = Files.createTempFile(
                file.toAbsolutePath().getParent(),
                "catalogo-",
                ".tmp");

        try {

            byte[] bytes = text.toString()
                    .getBytes(StandardCharsets.UTF_8);

            try (FileChannel canal = FileChannel.open(
                    temporario,
                    StandardOpenOption.WRITE)) {

                ByteBuffer buffer =
                        ByteBuffer.wrap(bytes);

                while (buffer.hasRemaining()) {
                    canal.write(buffer);
                }

                canal.force(true);
            }

            movimentacao.mover(temporario, file);
            revisao = proximaRevisao;

        } catch (IOException | RuntimeException error) {

            try {

                Files.deleteIfExists(temporario);

            } catch (IOException limpeza) {

                error.addSuppressed(limpeza);
            }

            throw error;
        }
    }


    // VALIDACAO

    private static void validarReplica(String replica) {

        if (replica == null
                || !replica.matches("[A-Za-z0-9_-]{1,64}")) {

            throw new IllegalArgumentException(
                    "Replica invalida");
        }
    }


    // ADICIONAR CHUNK

    public synchronized void add(
            String id,
            long from,
            long to,
            long size) throws IOException {

        if (entries.containsKey(id)) {
            return;
        }

        entries.put(
                id,
                new Entry(id, from, to, size));

        try {

            save();

        } catch (IOException | RuntimeException error) {

            entries.remove(id);

            throw error;
        }
    }


    // CONFIRMAR COPIA ATRAVES DE ACK

    public synchronized boolean ack(
            String id,
            String replica,
            int quorum) throws IOException {

        Entry entry = entries.get(id);

        if (entry == null) {
            return false;
        }

        validarReplica(replica);

        long contadorAnterior = ultimaGeracao;

        Long geracaoAnterior =
                entry.replicas.get(replica);

        boolean durableAnterior = entry.durable;

        // Cada ACK valido confirma uma nova geracao.

        long novaGeracao =
                Math.incrementExact(ultimaGeracao);

        ultimaGeracao = novaGeracao;

        entry.replicas.put(replica, novaGeracao);

        boolean becameDurable =
                geracaoAnterior == null
                        && !entry.durable
                        && entry.replicas.size() >= quorum;

        entry.durable |= becameDurable;

        try {

            save();

        } catch (IOException | RuntimeException error) {

            ultimaGeracao = contadorAnterior;

            entry.durable = durableAnterior;

            if (geracaoAnterior == null) {

                entry.replicas.remove(replica);

            } else {

                entry.replicas.put(
                        replica, geracaoAnterior);
            }

            throw error;
        }

        return becameDurable;
    }


    // ADICIONAR COPIA ATRAVES DE INVENTARIO

    public synchronized boolean adicionarReplica(
            String chunkId,
            String replica) throws IOException {

        Entry entry = entries.get(chunkId);

        if (entry == null) {
            return false;
        }

        validarReplica(replica);

        // Inventario repetido preserva a geracao.

        if (entry.replicas.containsKey(replica)) {
            return true;
        }

        long contadorAnterior = ultimaGeracao;

        long novaGeracao =
                Math.incrementExact(ultimaGeracao);

        ultimaGeracao = novaGeracao;

        entry.replicas.put(replica, novaGeracao);

        try {

            save();

        } catch (IOException | RuntimeException error) {

            entry.replicas.remove(replica);

            ultimaGeracao = contadorAnterior;

            throw error;
        }

        return true;
    }


    // CONSULTAR GERACAO DA COPIA

    public synchronized OptionalLong geracaoReplica(
            String chunkId,
            String replica) {

        Entry entry = entries.get(chunkId);

        if (entry == null) {
            return OptionalLong.empty();
        }

        Long geracao = entry.replicas.get(replica);

        return geracao == null
                ? OptionalLong.empty()
                : OptionalLong.of(geracao);
    }


    // REMOVER COPIA

    public synchronized boolean removerReplica(
            String chunkId,
            String replica) throws IOException {

        Entry entry = entries.get(chunkId);

        if (entry == null
                || !entry.replicas.containsKey(replica)) {

            return false;
        }

        Map<String, Long> anteriores =
                new LinkedHashMap<>(entry.replicas);

        entry.replicas.remove(replica);

        try {

            save();

        } catch (IOException | RuntimeException error) {

            entry.replicas.clear();

            entry.replicas.putAll(anteriores);

            throw error;
        }

        // O contador global nunca diminui
        // quando uma associacao e removida.

        return true;
    }


    // REMOVER APENAS SE A GERACAO CORRESPONDER

    public synchronized boolean removerReplicaSeGeracao(
            String chunkId,
            String replica,
            long geracaoEsperada) throws IOException {

        OptionalLong atual =
                geracaoReplica(chunkId, replica);

        if (atual.isEmpty()
                || atual.getAsLong() != geracaoEsperada) {

            return false;
        }

        return removerReplica(chunkId, replica);
    }


    // Manifesto: captura imutavel sob o monitor; serializacao fora dele.
    record EntradaManifesto(String id, long from, long to, long size,
                            boolean durable, Map<String, Long> replicas) {}

    record CapturaManifesto(long revisao, long ultimaGeracao,
                            List<EntradaManifesto> entradas) {
        byte[] serializar() {
            StringBuilder texto = new StringBuilder("GERACAO;")
                    .append(ultimaGeracao).append('\n');
            entradas.stream().sorted(Comparator.comparing(EntradaManifesto::id)).forEach(e -> {
                StringJoiner ids = new StringJoiner(",");
                StringJoiner geracoes = new StringJoiner(",");
                new TreeMap<>(e.replicas()).forEach((id, g) -> {
                    ids.add(id); geracoes.add(Long.toString(g));
                });
                texto.append(e.id()).append(';').append(e.from()).append(';')
                        .append(e.to()).append(';').append(e.size()).append(';')
                        .append(ids).append(';').append(e.durable() ? "DURAVEL" : "SELADO")
                        .append(';').append(geracoes).append('\n');
            });
            return texto.toString().getBytes(StandardCharsets.UTF_8);
        }
    }

    synchronized CapturaManifesto capturarManifesto() {
        return new CapturaManifesto(revisao, ultimaGeracao, entries.values().stream()
                .map(e -> new EntradaManifesto(e.id, e.from, e.to, e.size,
                        e.durable, Map.copyOf(e.replicas))).toList());
    }

    public byte[] paraManifesto() {
        return capturarManifesto().serializar();
    }

    public synchronized long revisao() { return revisao; }

    private record ManifestoLido(long geracao, Map<String, Entry> entradas) {}

    private static ManifestoLido interpretarManifesto(byte[] bytes) throws IOException {
        try {
            String texto = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            String[] linhas = texto.split("\n", -1);
            String[] cab = linhas[0].split(";", -1);
            if (cab.length != 2 || !cab[0].equals("GERACAO") || !cab[1].matches("[0-9]+")
                    || !texto.endsWith("\n")) throw new IllegalArgumentException("Cabecalho invalido");
            long contador = Long.parseLong(cab[1]);
            Map<String, Entry> novas = new LinkedHashMap<>();
            Set<Long> geracoes = new HashSet<>();
            for (int i = 1; i < linhas.length - 1; i++) {
                String[] f = linhas[i].split(";", -1);
                if (f.length != 7 || !f[0].matches("[a-f0-9]{64}"))
                    throw new IllegalArgumentException("Chunk invalido");
                for (int j = 1; j <= 3; j++) if (!f[j].matches("[0-9]+"))
                    throw new IllegalArgumentException("Numero invalido");
                Entry e = new Entry(f[0], Long.parseLong(f[1]), Long.parseLong(f[2]), Long.parseLong(f[3]));
                if (e.from < 1 || e.to < e.from || e.size < 16
                        || !(f[5].equals("SELADO") || f[5].equals("DURAVEL")))
                    throw new IllegalArgumentException("Intervalo, tamanho ou estado invalido");
                e.durable = f[5].equals("DURAVEL");
                String[] ids = f[4].isEmpty() ? new String[0] : f[4].split(",", -1);
                String[] gs = f[6].isEmpty() ? new String[0] : f[6].split(",", -1);
                if (ids.length != gs.length) throw new IllegalArgumentException("Geracoes em falta");
                for (int j = 0; j < ids.length; j++) {
                    validarReplica(ids[j]);
                    if (!gs[j].matches("[0-9]+")) throw new IllegalArgumentException("Geracao invalida");
                    long g = Long.parseLong(gs[j]);
                    if (g <= 0 || g > contador || !geracoes.add(g)
                            || e.replicas.putIfAbsent(ids[j], g) != null)
                        throw new IllegalArgumentException("Associacao ou geracao duplicada/invalida");
                }
                if (novas.putIfAbsent(e.id, e) != null) throw new IllegalArgumentException("Chunk duplicado");
            }
            return new ManifestoLido(contador, novas);
        } catch (IllegalArgumentException | java.nio.charset.CharacterCodingException error) {
            throw new IOException("Manifesto de catalogo invalido", error);
        }
    }

    public static void validarManifesto(byte[] bytes) throws IOException {
        interpretarManifesto(bytes);
    }

    // Substituicao transacional; usar na recuperacao, antes de aceitar trafego normal.
    public void deManifesto(byte[] bytes) throws IOException {
        ManifestoLido lido = interpretarManifesto(bytes);
        synchronized (this) {
            Map<String, Entry> anteriores = new LinkedHashMap<>(entries);
            long contadorAnterior = ultimaGeracao;
            entries.clear();
            entries.putAll(lido.entradas());
            // Nunca reutilizar geracoes ja atribuidas nesta instancia.
            ultimaGeracao = Math.max(contadorAnterior, lido.geracao());
            try {
                save();
            } catch (IOException | RuntimeException error) {
                entries.clear(); entries.putAll(anteriores);
                ultimaGeracao = contadorAnterior;
                throw error;
            }
        }
    }

    // CONSULTAS DO CATALOGO

    public synchronized Snapshot get(String id) {

        Entry entry = entries.get(id);

        return entry == null
                ? null
                : snapshot(entry);
    }

    public synchronized List<Snapshot> all() {

        return entries.values().stream()
                .map(ChunkCatalog::snapshot)
                .toList();
    }

    public synchronized List<Snapshot> chunksEntre(long de, long ate) {
        if (de < 1 || ate < de) throw new IllegalArgumentException("Intervalo LSN invalido");
        return entries.values().stream()
                .filter(e -> e.from <= ate && e.to >= de)
                .map(ChunkCatalog::snapshot)
                .sorted(java.util.Comparator.comparingLong(Snapshot::from).thenComparing(Snapshot::id))
                .toList();
    }

    public synchronized long countDurable() {

        return entries.values().stream()
                .filter(entry -> entry.durable)
                .count();
    }

    private static Snapshot snapshot(Entry entry) {

        return new Snapshot(
                entry.id,
                entry.from,
                entry.to,
                entry.size,
                Set.copyOf(entry.replicas.keySet()),
                entry.durable);
    }
}