package tpf;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.LinkOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.TreeSet;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.util.regex.Pattern;

/** Analisador offline do arquivo distribuído. */
public final class ArquivoCheck {
    private ArquivoCheck() { }

    public enum Categoria {
        NUNCA_SELADO, SELADO_SEM_DURAVEL, DURAVEL_PERDIDO, INCONCLUSIVO
    }

    public record Perda(long lsn, Categoria categoria) { }

    public record Durabilidade(boolean comparacaoDisponivel, boolean evidenciasCompletas,
                               long totalReferencia, long totalFinal, long presentes,
                               List<Perda> perdas, List<Long> lsnReutilizados,
                               List<String> avisos) {
        public Durabilidade {
            perdas = List.copyOf(perdas);
            lsnReutilizados = List.copyOf(lsnReutilizados);
            avisos = List.copyOf(avisos);
        }

        public long contar(Categoria categoria) {
            return perdas.stream().filter(p -> p.categoria() == categoria).count();
        }

        public boolean conclusiva() {
            return comparacaoDisponivel && evidenciasCompletas
                    && lsnReutilizados.isEmpty() && contar(Categoria.INCONCLUSIVO) == 0;
        }
    }

    private record Intervalo(long de, long ate) {
        boolean contem(long lsn) { return de <= lsn && lsn <= ate; }
    }

    private static final Pattern ID = Pattern.compile("[a-f0-9]{64}");
    // Formato emitido por LeaderBot.selar().
    private static final Pattern SELADO = Pattern.compile(
            "chunkId=([a-f0-9]{64}),lsn=([0-9]+)-([0-9]+),tamanho=([0-9]+),motivo=.+");

    private static final class Evidencias {
        final Map<String, Intervalo> selados = new HashMap<>();
        final Set<String> duraveis = new HashSet<>();
        final Set<String> ambiguos = new HashSet<>();
        final List<String> avisos = new ArrayList<>();
        boolean completas;

        Evidencias(boolean completas) { this.completas = completas; }
        void problema(String mensagem) {
            completas = false;
            avisos.add(mensagem);
        }
    }

    /**
     * eventosCompletos deve ser true apenas para uma cópia integral dos eventos
     * da execução de referência, recolhida no mesmo ponto de corte do log.
     * A ausência de eventos não prova nada se essa condição não for satisfeita.
     */
    public static Durabilidade analisarDurabilidade(Path referencia, Path finalLog,
                                                    Path eventosReferencia,
                                                    boolean eventosCompletos) {
        List<String> avisos = new ArrayList<>();
        Map<Long, String> antes = null;
        Map<Long, String> depois = null;
        try { antes = lerLog(referencia); }
        catch (IOException e) { avisos.add("Referência indisponível: " + e.getMessage()); }
        try { depois = lerLog(finalLog); }
        catch (IOException e) { avisos.add("Log final indisponível: " + e.getMessage()); }
        if (antes == null || depois == null) {
            return new Durabilidade(false, false, antes == null ? -1 : antes.size(),
                    depois == null ? -1 : depois.size(), -1, List.of(), List.of(), avisos);
        }

        Evidencias ev = lerEventos(eventosReferencia, eventosCompletos);
        avisos.addAll(ev.avisos);
        List<Perda> perdas = new ArrayList<>();
        List<Long> reutilizados = new ArrayList<>();
        long presentes = 0;
        for (var registo : antes.entrySet()) {
            long lsn = registo.getKey();
            String encontrado = depois.get(lsn);
            if (encontrado == null) {
                perdas.add(new Perda(lsn, classificar(lsn, ev)));
            } else if (!registo.getValue().equals(encontrado)) {
                // Após recuperação, o mesmo LSN pode identificar outro registo.
                // Não o apresentar como recuperado nem como LSN ausente.
                reutilizados.add(lsn);
            } else {
                presentes++;
            }
        }
        if (!reutilizados.isEmpty()) avisos.add("LSN com conteúdo diferente no log final; verificar reutilização.");
        return new Durabilidade(true, ev.completas, antes.size(), depois.size(), presentes,
                perdas, reutilizados, avisos);
    }

    private static Map<Long, String> lerLog(Path ficheiro) throws IOException {
        if (ficheiro == null) throw new IOException("caminho não indicado");
        Map<Long, String> registos = new TreeMap<>();
        int numero = 0;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            numero++;
            try {
                String[] p = linha.split(";", 5);
                if (p.length != 5) throw new IllegalArgumentException();
                long lsn = Long.parseLong(p[0]);
                Long.parseLong(p[1]);
                Base64.getDecoder().decode(p[4]);
                if (lsn <= 0 || registos.putIfAbsent(lsn, linha) != null)
                    throw new IllegalArgumentException();
            } catch (IllegalArgumentException e) {
                throw new IOException(ficheiro + ": registo inválido ou LSN duplicado na linha " + numero, e);
            }
        }
        return registos;
    }

    private static Evidencias lerEventos(Path ficheiro, boolean completos) {
        Evidencias ev = new Evidencias(completos);
        if (!completos) ev.avisos.add("Completude dos eventos de referência não confirmada.");
        if (ficheiro == null) {
            ev.problema("Ficheiro de eventos de referência não indicado.");
            return ev;
        }
        List<String> linhas;
        try { linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8); }
        catch (IOException e) {
            ev.problema("Eventos indisponíveis: " + e.getMessage());
            return ev;
        }
        int numero = 0;
        for (String linha : linhas) {
            numero++;
            String[] p = linha.split(";", 3);
            try {
                if (p.length != 3 || p[1].isBlank()) throw new IllegalArgumentException();
                Instant.parse(p[0]);
                if (p[1].equals("SELADO")) {
                    var m = SELADO.matcher(p[2]);
                    if (!m.matches()) throw new IllegalArgumentException();
                    String id = m.group(1);
                    long de = Long.parseLong(m.group(2));
                    long ate = Long.parseLong(m.group(3));
                    long tamanho = Long.parseLong(m.group(4));
                    if (de <= 0 || ate < de || tamanho <= 0) throw new IllegalArgumentException();
                    Intervalo intervalo = new Intervalo(de, ate);
                    Intervalo anterior = ev.selados.putIfAbsent(id, intervalo);
                    if (anterior != null && !anterior.equals(intervalo)) {
                        ev.ambiguos.add(id);
                        ev.problema("Intervalos SELADO contraditórios: " + id);
                    }
                } else if (p[1].equals("DURAVEL")) {
                    if (!ID.matcher(p[2]).matches()) throw new IllegalArgumentException();
                    if (!ev.selados.containsKey(p[2])) {
                        ev.ambiguos.add(p[2]);
                        ev.problema("DURAVEL sem SELADO anterior: " + p[2]);
                    }
                    ev.duraveis.add(p[2]);
                }
            } catch (RuntimeException e) {
                ev.problema("Evento inválido na linha " + numero);
            }
        }
        return ev;
    }

    private static Categoria classificar(long lsn, Evidencias ev) {
        String id = null;
        for (var entrada : ev.selados.entrySet()) {
            if (!entrada.getValue().contem(lsn)) continue;
            if (id != null || ev.ambiguos.contains(entrada.getKey())) return Categoria.INCONCLUSIVO;
            id = entrada.getKey();
        }
        // Evidência positiva de durabilidade é suficiente mesmo num log parcial.
        if (id != null && ev.duraveis.contains(id)) return Categoria.DURAVEL_PERDIDO;
        if (!ev.completas) return Categoria.INCONCLUSIVO;
        return id == null ? Categoria.NUNCA_SELADO : Categoria.SELADO_SEM_DURAVEL;
    }

    public static String relatorioDurabilidade(Durabilidade d) {
        StringBuilder out = new StringBuilder("=== 1. DURABILIDADE ===\n");
        out.append("Análise: ").append(d.conclusiva() ? "CONCLUSIVA" : "INCONCLUSIVA").append('\n');
        if (!d.comparacaoDisponivel()) {
            out.append("Não foi possível comparar os LSN. Contagens indisponíveis.\n");
        } else {
            out.append("LSN de referência: ").append(d.totalReferencia()).append('\n');
            out.append("LSN no log final: ").append(d.totalFinal()).append('\n');
            out.append("Registos de referência presentes: ").append(d.presentes()).append('\n');
            out.append("LSN de referência ausentes: ").append(d.perdas().size()).append('\n');
            Map<Categoria, List<Long>> grupos = new EnumMap<>(Categoria.class);
            for (Categoria c : Categoria.values()) grupos.put(c, new ArrayList<>());
            for (Perda p : d.perdas()) grupos.get(p.categoria()).add(p.lsn());
            for (Categoria c : Categoria.values()) {
                out.append(c).append(": ").append(grupos.get(c).size())
                        .append(" — LSN ").append(grupos.get(c)).append('\n');
            }
            out.append("LSN com conteúdo divergente: ").append(d.lsnReutilizados()).append('\n');
            if (d.contar(Categoria.DURAVEL_PERDIDO) > 0) out.append("VIOLAÇÃO DE DURABILIDADE DETETADA\n");
            else if (!d.conclusiva()) out.append("Zero perdas duráveis confirmadas não prova ausência de perdas duráveis.\n");
        }
        for (String aviso : d.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    /** As três categorias contam chunks, não ficheiros. */
    public record Contagens(int abaixo, int igual, int acima) { }

    public record ReplicacaoChunk(String chunkId, boolean conhecido,
                                  Set<String> catalogadas, Set<String> fisicas,
                                  Set<String> validas, Set<String> corrompidas,
                                  Set<String> semCabecalho, Set<String> naoObservadas) {
        public ReplicacaoChunk {
            catalogadas = ordenado(catalogadas);
            fisicas = ordenado(fisicas);
            validas = ordenado(validas);
            corrompidas = ordenado(corrompidas);
            semCabecalho = ordenado(semCabecalho);
            naoObservadas = ordenado(naoObservadas);
        }
        public Set<String> ausentes() {
            Set<String> resultado = new TreeSet<>(catalogadas);
            resultado.removeAll(fisicas);
            resultado.removeAll(naoObservadas);
            return ordenado(resultado);
        }
        public Set<String> naoCatalogadas() {
            Set<String> resultado = new TreeSet<>(fisicas);
            resultado.removeAll(catalogadas);
            return ordenado(resultado);
        }
    }

    public record Replicacao(int r, List<ReplicacaoChunk> chunks,
                             Contagens catalogadas, Contagens fisicas, Contagens validas,
                             List<String> avisos) {
        public Replicacao {
            chunks = List.copyOf(chunks);
            avisos = List.copyOf(avisos);
        }
        public boolean conclusiva() { return avisos.isEmpty(); }
    }

    public record OcupacaoReplica(String replica, OptionalLong bytesOperacionais,
                                  OptionalLong quotaBytes, OptionalDouble percentagem,
                                  OptionalLong bytesBinFisicos, OptionalLong bytesCabecalhos,
                                  OptionalLong bytesOutros, boolean conclusiva,
                                  List<String> avisos) {
        public OcupacaoReplica {
            avisos = List.copyOf(avisos);
        }
    }

    public record Ocupacao(List<OcupacaoReplica> replicas, OptionalDouble desvioPadraoPercentagens,
                           int percentagensIncluidas, boolean conclusiva, List<String> avisos) {
        public Ocupacao {
            replicas = List.copyOf(replicas);
            avisos = List.copyOf(avisos);
        }
    }

    public record ReparacaoPorFalha(String replica, Instant instanteFalha,
                                    Optional<Instant> instanteMorta, Optional<Duration> tempoDeteccao,
                                    Optional<Instant> primeiraReparacao, Optional<Duration> atrasoReparacao,
                                    Optional<Instant> ultimoAck, Optional<Duration> duracaoReparacoes,
                                    Set<String> chunksReparados, List<String> resultadosCiclos,
                                    boolean conclusiva, List<String> avisos) {
        public ReparacaoPorFalha {
            chunksReparados = ordenado(chunksReparados);
            resultadosCiclos = List.copyOf(resultadosCiclos);
            avisos = List.copyOf(avisos);
        }
    }

    public record Reparacoes(List<ReparacaoPorFalha> falhas, boolean conclusiva, List<String> avisos) {
        public Reparacoes {
            falhas = List.copyOf(falhas);
            avisos = List.copyOf(avisos);
        }
    }

    public record ZeroKnowledgeOcorrencia(String replica, String ficheiro, long offsetBytes,
                                          List<Long> lsnReferencias) {
        public ZeroKnowledgeOcorrencia {
            lsnReferencias = List.copyOf(lsnReferencias);
        }
    }

    public record ZeroKnowledge(long sequenciasPesquisadas, List<ZeroKnowledgeOcorrencia> ocorrencias,
                                boolean conclusiva, List<String> avisos) {
        public ZeroKnowledge {
            ocorrencias = List.copyOf(ocorrencias);
            avisos = List.copyOf(avisos);
        }
    }

    public record IntegridadeReplica(String replica, long eventosIntegridade, long eventosPosseFalhou,
                                     long respostasIncorretas, long timeouts, long motivosDesconhecidos,
                                     Set<String> chunksDistintos) {
        public IntegridadeReplica {
            chunksDistintos = ordenado(chunksDistintos);
        }
    }

    public record Integridade(List<IntegridadeReplica> replicas, boolean evidenciaCompleta,
                              List<String> avisos) {
        public Integridade {
            replicas = List.copyOf(replicas);
            avisos = List.copyOf(avisos);
        }
    }

    private static Set<String> ordenado(Set<String> valores) {
        return Collections.unmodifiableSet(new TreeSet<>(valores));
    }

    private static final Pattern REPLICA_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final Pattern BIN = Pattern.compile("([a-f0-9]{64})\\.bin");

    // Não instanciar ChunkCatalog: o seu construtor pode migrar e reescrever o formato antigo.
    private static Map<String, Set<String>> lerCatalogoReplicacao(Path ficheiro) throws IOException {
        List<String> linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8);
        Map<String, Set<String>> catalogo = new TreeMap<>();
        boolean novo = !linhas.isEmpty() && linhas.get(0).startsWith("GERACAO;");
        long contador = 0;
        Set<Long> geracoes = new HashSet<>();
        int i = 0;
        try {
            if (novo) {
                String[] cab = linhas.get(i++).split(";", -1);
                if (cab.length != 2 || (contador = Long.parseLong(cab[1])) < 0)
                    throw new IllegalArgumentException();
            }
            for (; i < linhas.size(); i++) {
                if (linhas.get(i).isBlank()) continue;
                String[] f = linhas.get(i).split(";", -1);
                if (f.length != (novo ? 7 : 6) || !ID.matcher(f[0]).matches())
                    throw new IllegalArgumentException();
                long de = Long.parseLong(f[1]), ate = Long.parseLong(f[2]), tamanho = Long.parseLong(f[3]);
                if (de <= 0 || ate < de || tamanho <= 0
                        || !(f[5].equals("SELADO") || f[5].equals("DURAVEL")))
                    throw new IllegalArgumentException();
                String[] ids = f[4].isEmpty() ? new String[0] : f[4].split(",", -1);
                String[] gs = !novo || f[6].isEmpty() ? new String[0] : f[6].split(",", -1);
                if (novo && ids.length != gs.length) throw new IllegalArgumentException();
                Set<String> replicas = new TreeSet<>();
                for (int j = 0; j < ids.length; j++) {
                    if (!REPLICA_ID.matcher(ids[j]).matches() || !replicas.add(ids[j]))
                        throw new IllegalArgumentException();
                    if (novo) {
                        long g = Long.parseLong(gs[j]);
                        if (g <= 0 || g > contador || !geracoes.add(g)) throw new IllegalArgumentException();
                    }
                }
                if (catalogo.putIfAbsent(f[0], replicas) != null) throw new IllegalArgumentException();
            }
        } catch (IllegalArgumentException e) {
            throw new IOException("Catálogo inválido na linha " + (i + 1), e);
        }
        return catalogo;
    }

    private static final class CopiasObservadas {
        final Set<String> fisicas = new TreeSet<>();
        final Set<String> validas = new TreeSet<>();
        final Set<String> corrompidas = new TreeSet<>();
        final Set<String> semCabecalho = new TreeSet<>();
    }

    private static String hashFicheiro(Path bin) throws IOException {
        MessageDigest digest;
        try { digest = MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
        try (var in = Files.newInputStream(bin)) {
            byte[] buffer = new byte[8192];
            int n;
            while ((n = in.read(buffer)) != -1) digest.update(buffer, 0, n);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * Recebe o R efetivo do ensaio (pode ter sido alterado por /config r).
     * As pastas devem ser cópias estáveis de dados-replica-ID, com subpasta chunks.
     * Não usa a master key, nem abre serviços ou escreve ficheiros.
     */
    public static Replicacao analisarReplicacao(Path catalogoFile, List<Path> pastas, int r)
            throws IOException {
        if (r <= 0) throw new IllegalArgumentException("R deve ser positivo");
        if (pastas.isEmpty()) throw new IllegalArgumentException("Indicar pelo menos uma pasta de réplica");
        Map<String, Set<String>> catalogo = lerCatalogoReplicacao(catalogoFile);
        Map<String, CopiasObservadas> observadas = new TreeMap<>();
        List<String> avisos = new ArrayList<>();
        Set<String> indicadas = new TreeSet<>(), inspecionadas = new TreeSet<>();
        for (Path pasta : pastas) {
            String nome = pasta.toAbsolutePath().normalize().getFileName().toString();
            String prefixo = "dados-replica-";
            if (!nome.startsWith(prefixo)) throw new IOException("Nome de pasta de réplica inválido: " + pasta);
            String replica = nome.substring(prefixo.length());
            if (!REPLICA_ID.matcher(replica).matches() || !indicadas.add(replica))
                throw new IOException("Identificador de réplica inválido ou duplicado: " + replica);
            Path chunks = pasta.resolve("chunks");
            List<Path> bins;
            try (var ficheiros = Files.list(chunks)) {
                bins = ficheiros.sorted().toList();
            } catch (IOException | UncheckedIOException e) {
                avisos.add("Réplica não inspecionada: " + replica + " (" + e.getMessage() + ")");
                continue;
            }
            inspecionadas.add(replica);
            for (Path bin : bins) {
                var m = BIN.matcher(bin.getFileName().toString());
                if (!m.matches()) continue; // não contar manifesto.bin, staging ou .hdr isolados
                String id = m.group(1);
                if (!Files.isRegularFile(bin, LinkOption.NOFOLLOW_LINKS)) {
                    avisos.add("Ficheiro .bin não regular: " + bin);
                    inspecionadas.remove(replica);
                    continue;
                }
                CopiasObservadas c = observadas.computeIfAbsent(id, k -> new CopiasObservadas());
                c.fisicas.add(replica);
                boolean cabecalho = Files.isRegularFile(chunks.resolve(id + ".hdr"), LinkOption.NOFOLLOW_LINKS);
                if (!cabecalho) c.semCabecalho.add(replica);
                try {
                    if (!hashFicheiro(bin).equals(id)) c.corrompidas.add(replica);
                    else if (cabecalho) c.validas.add(replica);
                } catch (IOException e) {
                    avisos.add("Hash não verificável: " + replica + "/" + id + " (" + e.getMessage() + ")");
                }
            }
        }
        Set<String> ids = new TreeSet<>(catalogo.keySet());
        ids.addAll(observadas.keySet());
        Set<String> naoInspecionadas = new TreeSet<>();
        List<ReplicacaoChunk> resultado = new ArrayList<>();
        int[][] totais = new int[3][3];
        for (String id : ids) {
            boolean conhecido = catalogo.containsKey(id);
            Set<String> cat = catalogo.getOrDefault(id, Set.of());
            CopiasObservadas c = observadas.getOrDefault(id, new CopiasObservadas());
            Set<String> naoObservadas = new TreeSet<>(cat);
            naoObservadas.removeAll(inspecionadas);
            naoObservadas.removeAll(c.fisicas);
            naoInspecionadas.addAll(naoObservadas);
            resultado.add(new ReplicacaoChunk(id, conhecido, cat, c.fisicas, c.validas,
                    c.corrompidas, c.semCabecalho, naoObservadas));
            // Totais do arquivo conhecido; órfãos são apresentados separadamente.
            if (conhecido) {
                int[] quantidades = {cat.size(), c.fisicas.size(), c.validas.size()};
                for (int j = 0; j < 3; j++) totais[j][Integer.compare(quantidades[j], r) + 1]++;
            }
        }
        for (String replica : naoInspecionadas) avisos.add("Associações em réplica não inspecionada: " + replica);
        return new Replicacao(r, resultado, contagens(totais[0]), contagens(totais[1]),
                contagens(totais[2]), avisos);
    }

    private static Contagens contagens(int[] n) { return new Contagens(n[0], n[1], n[2]); }

    public static String relatorioReplicacao(Replicacao r) {
        StringBuilder out = new StringBuilder("=== 2. REPLICAÇÃO FINAL ===\nR: ").append(r.r()).append('\n');
        out.append("Análise: ").append(r.conclusiva() ? "CONCLUSIVA" : "INCONCLUSIVA (observações parciais)").append('\n');
        out.append("Chunks conhecidos: abaixo / igual / acima de R\n");
        String[] nomes = {"Catalogadas", "Físicas observadas", "Hash válido + .hdr observado"};
        Contagens[] contagens = {r.catalogadas(), r.fisicas(), r.validas()};
        for (int i = 0; i < nomes.length; i++) {
            Contagens c = contagens[i];
            out.append(nomes[i]).append(": ").append(c.abaixo()).append(" / ")
                    .append(c.igual()).append(" / ").append(c.acima()).append('\n');
        }
        for (ReplicacaoChunk c : r.chunks()) {
            out.append(c.chunkId()).append(c.conhecido() ? "" : " [CHUNK DESCONHECIDO]")
                    .append("\n  Catalogadas: ").append(c.catalogadas())
                    .append("\n  Físicas: ").append(c.fisicas())
                    .append("\n  Válidas por hash + .hdr: ").append(c.validas())
                    .append("\n  Ausentes: ").append(c.ausentes())
                    .append("\n  Não catalogadas: ").append(c.naoCatalogadas())
                    .append("\n  Corrompidas: ").append(c.corrompidas())
                    .append("\n  Sem cabeçalho: ").append(c.semCabecalho())
                    .append("\n  Não observadas: ").append(c.naoObservadas()).append('\n');
        }
        out.append("Hash e presença de .hdr não comprovam autenticação AES-GCM.\n");
        for (String aviso : r.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    private static final String QUOTA_FILE = "quota-bytes.txt";

    private static final class SomaBytes {
        long valor;
        boolean disponivel = true;

        void adicionar(Path ficheiro, String descricao, List<String> avisos) {
            try {
                valor = Math.addExact(valor, Files.size(ficheiro));
            } catch (IOException | ArithmeticException e) {
                disponivel = false;
                avisos.add(descricao + " não mensurável: " + ficheiro + " (" + e.getMessage() + ")");
            }
        }

        OptionalLong resultado() {
            return disponivel ? OptionalLong.of(valor) : OptionalLong.empty();
        }
    }

    /**
     * A quota é lida da metadata gravada pela réplica. A métrica operacional
     * repete a regra de used(): só .bin diretos, com nome válido, hash correto
     * e .hdr regular são contabilizados.
     */
    public static Ocupacao analisarOcupacao(List<Path> pastas) {
        if (pastas == null || pastas.isEmpty())
            throw new IllegalArgumentException("Indicar pelo menos uma pasta de réplica");
        List<OcupacaoReplica> resultados = new ArrayList<>();
        List<String> avisos = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        List<Double> percentagens = new ArrayList<>();

        for (Path pasta : pastas) {
            if (pasta == null) throw new IllegalArgumentException("Pasta de réplica não indicada");
            Path fileName = pasta.toAbsolutePath().normalize().getFileName();
            if (fileName == null) throw new IllegalArgumentException("Pasta de réplica inválida: " + pasta);
            String nome = fileName.toString();
            if (!nome.startsWith("dados-replica-"))
                throw new IllegalArgumentException("Nome de pasta de réplica inválido: " + pasta);
            String replica = nome.substring("dados-replica-".length());
            if (!REPLICA_ID.matcher(replica).matches() || !ids.add(replica))
                throw new IllegalArgumentException("Identificador de réplica inválido ou duplicado: " + replica);

            List<String> avisosReplica = new ArrayList<>();
            SomaBytes operacional = new SomaBytes();
            SomaBytes fisicosBin = new SomaBytes();
            SomaBytes cabecalhos = new SomaBytes();
            SomaBytes outros = new SomaBytes();
            boolean arvoreDisponivel = true;
            Path chunks = pasta.resolve("chunks");
            List<Path> ficheiros;
            try (var paths = Files.walk(pasta)) {
                ficheiros = paths.sorted().toList();
            } catch (IOException | UncheckedIOException e) {
                ficheiros = List.of();
                arvoreDisponivel = false;
                avisosReplica.add("Pasta não inspecionada: " + e.getMessage());
            }

            for (Path ficheiro : ficheiros) {
                if (ficheiro.equals(pasta) || Files.isDirectory(ficheiro, LinkOption.NOFOLLOW_LINKS)) continue;
                if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS)) {
                    if (Files.isSymbolicLink(ficheiro)) {
                        arvoreDisponivel = false;
                        avisosReplica.add("Ficheiro simbólico ignorado: " + ficheiro);
                    }
                    continue;
                }
                boolean emChunks = ficheiro.startsWith(chunks);
                String nomeFicheiro = ficheiro.getFileName().toString();
                if (emChunks && nomeFicheiro.endsWith(".bin")) {
                    fisicosBin.adicionar(ficheiro, "Bytes físicos .bin", avisosReplica);
                    if (!chunks.equals(ficheiro.getParent())) continue;
                    var m = BIN.matcher(nomeFicheiro);
                    if (!m.matches()) continue;
                    Path hdr = chunks.resolve(m.group(1) + ".hdr");
                    if (!Files.isRegularFile(hdr, LinkOption.NOFOLLOW_LINKS)) continue;
                    try {
                        if (hashFicheiro(ficheiro).equals(m.group(1)))
                            operacional.adicionar(ficheiro, "Bytes operacionais", avisosReplica);
                    } catch (IOException e) {
                        operacional.disponivel = false;
                        avisosReplica.add("Hash não verificável para ocupação: " + ficheiro
                                + " (" + e.getMessage() + ")");
                    }
                } else if (nomeFicheiro.endsWith(".hdr")) {
                    cabecalhos.adicionar(ficheiro, "Bytes de cabeçalhos", avisosReplica);
                } else {
                    outros.adicionar(ficheiro, "Outros bytes", avisosReplica);
                }
            }
            if (!Files.isDirectory(chunks, LinkOption.NOFOLLOW_LINKS)) {
                arvoreDisponivel = false;
                avisosReplica.add("Diretoria chunks indisponível: " + chunks);
            }

            OptionalLong quota = lerQuota(pasta.resolve(QUOTA_FILE), replica, avisosReplica);
            OptionalLong bytesOperacionais = arvoreDisponivel ? operacional.resultado() : OptionalLong.empty();
            OptionalDouble percentagem = OptionalDouble.empty();
            if (bytesOperacionais.isPresent() && quota.isPresent()) {
                percentagem = OptionalDouble.of(100.0 * bytesOperacionais.getAsLong() / quota.getAsLong());
                percentagens.add(percentagem.getAsDouble());
            }
            OptionalLong bytesBin = arvoreDisponivel ? fisicosBin.resultado() : OptionalLong.empty();
            OptionalLong bytesHdr = arvoreDisponivel ? cabecalhos.resultado() : OptionalLong.empty();
            OptionalLong bytesOutros = arvoreDisponivel ? outros.resultado() : OptionalLong.empty();
            boolean conclusiva = arvoreDisponivel && operacional.disponivel
                    && fisicosBin.disponivel && cabecalhos.disponivel && outros.disponivel
                    && quota.isPresent() && percentagem.isPresent();
            avisosReplica.forEach(a -> avisos.add(replica + ": " + a));
            resultados.add(new OcupacaoReplica(replica, bytesOperacionais, quota, percentagem,
                    bytesBin, bytesHdr, bytesOutros, conclusiva, avisosReplica));
        }

        OptionalDouble desvio = desvioPadraoPopulacional(percentagens);
        boolean conclusiva = resultados.stream().allMatch(OcupacaoReplica::conclusiva);
        return new Ocupacao(resultados, desvio, percentagens.size(), conclusiva, avisos);
    }

    private static OptionalLong lerQuota(Path ficheiro, String replica, List<String> avisos) {
        if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS)) {
            avisos.add("Quota desconhecida (metadata " + QUOTA_FILE + " ausente ou não regular).");
            return OptionalLong.empty();
        }
        try {
            long quota = Long.parseLong(Files.readString(ficheiro, StandardCharsets.US_ASCII).trim());
            if (quota <= 0) throw new NumberFormatException("quota não positiva");
            return OptionalLong.of(quota);
        } catch (IOException | NumberFormatException e) {
            avisos.add("Quota desconhecida para " + replica + ": " + e.getMessage());
            return OptionalLong.empty();
        }
    }

    private static OptionalDouble desvioPadraoPopulacional(List<Double> valores) {
        if (valores.isEmpty()) return OptionalDouble.empty();
        double media = valores.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
        double variancia = valores.stream().mapToDouble(v -> (v - media) * (v - media))
                .average().orElseThrow();
        return OptionalDouble.of(Math.sqrt(variancia));
    }

    public static String relatorioOcupacao(Ocupacao o) {
        StringBuilder out = new StringBuilder("=== 3. OCUPAÇÃO ===\n");
        out.append("Análise: ").append(o.conclusiva() ? "CONCLUSIVA" : "PARCIAL / INCONCLUSIVA").append('\n');
        out.append("Réplica | operacional/quota | ocupação | .bin físicos | .hdr | outros ficheiros\n");
        for (OcupacaoReplica r : o.replicas()) {
            out.append(r.replica()).append(" | ")
                    .append(valor(r.bytesOperacionais())).append('/')
                    .append(valor(r.quotaBytes())).append(" | ")
                    .append(r.percentagem().isPresent()
                            ? String.format(java.util.Locale.ROOT, "%.2f%%", r.percentagem().getAsDouble())
                            : "indisponível")
                    .append(" | ").append(valor(r.bytesBinFisicos()))
                    .append(" | ").append(valor(r.bytesCabecalhos()))
                    .append(" | ").append(valor(r.bytesOutros())).append('\n');
        }
        out.append("Desvio-padrão populacional (").append(o.percentagensIncluidas())
                .append(" percentagens): ")
                .append(o.desvioPadraoPercentagens().isPresent()
                        ? String.format(java.util.Locale.ROOT, "%.2f%%",
                        o.desvioPadraoPercentagens().getAsDouble())
                        : "indisponível")
                .append('\n');
        for (String aviso : o.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    private static final Pattern PEDIDO_REPARACAO = Pattern.compile("[A-Za-z0-9_-]{1,128}");

    private record FalhaInput(String replica, Instant instante) { }
    private record MorteReplica(String replica, Instant instante, Set<String> chunks) { }
    private record TransicaoMorta(String replica, Instant instante) { }
    private record StoreReparacao(String origem, String destino, Instant instante) { }
    private record AckReparacao(String destino, Instant instante) { }

    private static final class CicloReparacao {
        final String pedido;
        final String chunkId;
        final Instant inicio;
        final Map<String, StoreReparacao> stores = new HashMap<>();
        final List<AckReparacao> acks = new ArrayList<>();
        // Evidência bruta separada dos STORE/ACK aceites pelo correlacionador.
        final List<String> observacoes = new ArrayList<>();
        final List<String> problemas = new ArrayList<>();
        boolean limitesAmbiguos;
        Instant fim;
        String resultado;
        boolean valido = true;

        CicloReparacao(String pedido, String chunkId, Instant inicio) {
            this.pedido = pedido;
            this.chunkId = chunkId;
            this.inicio = inicio;
        }

        void invalidar(String motivo) {
            valido = false;
            problemas.add(motivo);
        }

        Optional<Duration> duracaoObservada() {
            return fim == null || limitesAmbiguos || fim.isBefore(inicio)
                    ? Optional.empty() : Optional.of(Duration.between(inicio, fim));
        }
    }

    private static final class FalhaAnalisada {
        final FalhaInput falha;
        final List<String> avisos = new ArrayList<>();
        final List<CicloReparacao> ciclos = new ArrayList<>();
        MorteReplica morte;
        Instant regresso;

        FalhaAnalisada(FalhaInput falha) { this.falha = falha; }
    }

    /**
     * Usa os eventos estruturados novos para ligar o início de uma ronda,
     * cada STORE/ACK e o seu fim, sem inferir causalidade apenas por proximidade temporal.
     */
    public static Reparacoes analisarReparacoes(Path pastaLider, Path falhasFile) {
        if (pastaLider == null)
            throw new IllegalArgumentException("Indicar a pasta do líder");
        List<String> avisos = new ArrayList<>();
        boolean evidenciaCompleta = true;
        List<String> linhasEventos;
        try {
            linhasEventos = Files.readAllLines(pastaLider.resolve("eventos-lider.txt"), StandardCharsets.UTF_8);
        } catch (IOException e) {
            linhasEventos = List.of();
            avisos.add("Eventos do líder indisponíveis: " + e.getMessage());
            evidenciaCompleta = false;
        }

        List<FalhaInput> entradasFalha = new ArrayList<>();
        boolean falhasDisponiveis = falhasFile != null;
        if (!falhasDisponiveis) {
            avisos.add("Análise por falha inconclusiva: falhas.txt não fornecido.");
            evidenciaCompleta = false;
        } else try {
            int numero = 0;
            for (String linha : Files.readAllLines(falhasFile, StandardCharsets.UTF_8)) {
                numero++;
                try {
                    String[] campos = linha.split(";", -1);
                    if (campos.length != 2 || !REPLICA_ID.matcher(campos[0]).matches())
                        throw new IllegalArgumentException();
                    entradasFalha.add(new FalhaInput(campos[0], Instant.parse(campos[1])));
                } catch (RuntimeException e) {
                    evidenciaCompleta = false;
                    avisos.add("falhas.txt inválido na linha " + numero);
                }
            }
        } catch (IOException e) {
            avisos.add("falhas.txt indisponível: " + e.getMessage());
            falhasDisponiveis = false;
            evidenciaCompleta = false;
        }
        entradasFalha.sort(Comparator.comparing(FalhaInput::instante).thenComparing(FalhaInput::replica));

        Map<String, List<Instant>> estadosMortaPendentes = new HashMap<>();
        Map<String, List<Instant>> regressos = new HashMap<>();
        List<MorteReplica> mortes = new ArrayList<>();
        List<TransicaoMorta> transicoesObservadas = new ArrayList<>();
        List<String> eventosSemInicio = new ArrayList<>();
        Map<String, CicloReparacao> ciclos = new HashMap<>();
        Map<String, Integer> reparacoesLegadas = new HashMap<>();
        int numeroEvento = 0;
        for (String linha : linhasEventos) {
            numeroEvento++;
            String[] campos = linha.split(";", 3);
            Instant instante;
            try {
                if (campos.length != 3) throw new IllegalArgumentException();
                instante = Instant.parse(campos[0]);
            } catch (RuntimeException e) {
                avisos.add("Evento do líder inválido na linha " + numeroEvento);
                evidenciaCompleta = false;
                continue;
            }
            String tipo = campos[1];
            String detalhe = campos[2];
            try {
                if (tipo.equals("ESTADO") && detalhe.startsWith("ESTADO ")
                        && detalhe.endsWith(" -> MORTA")) {
                    String[] estado = detalhe.split(" ", 3);
                    if (estado.length != 3 || !REPLICA_ID.matcher(estado[1]).matches())
                        throw new IllegalArgumentException();
                    estadosMortaPendentes.computeIfAbsent(estado[1], k -> new ArrayList<>()).add(instante);
                    transicoesObservadas.add(new TransicaoMorta(estado[1], instante));
                } else if (tipo.equals("REPLICA_MORTA")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 2 || !REPLICA_ID.matcher(dados[0]).matches())
                        throw new IllegalArgumentException();
                    List<Instant> transicoes = estadosMortaPendentes.get(dados[0]);
                    if (transicoes == null || transicoes.isEmpty()) {
                        throw new IllegalArgumentException("snapshot sem transição ESTADO MORTA");
                    }
                    Instant instanteMorta = transicoes.remove(transicoes.size() - 1);
                    Set<String> chunks = new TreeSet<>();
                    if (!dados[1].isEmpty()) {
                        for (String id : dados[1].split(",", -1)) {
                            if (!ID.matcher(id).matches() || !chunks.add(id))
                                throw new IllegalArgumentException();
                        }
                    }
                    mortes.add(new MorteReplica(dados[0], instanteMorta, ordenado(chunks)));
                } else if (tipo.equals("REGRESSO")) {
                    if (!REPLICA_ID.matcher(detalhe).matches()) throw new IllegalArgumentException();
                    regressos.computeIfAbsent(detalhe, k -> new ArrayList<>()).add(instante);
                } else if (tipo.equals("REPARACAO_INICIO")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 2 || !PEDIDO_REPARACAO.matcher(dados[0]).matches()
                            || !ID.matcher(dados[1]).matches()) throw new IllegalArgumentException();
                    CicloReparacao ciclo = new CicloReparacao(dados[0], dados[1], instante);
                    CicloReparacao anterior = ciclos.putIfAbsent(dados[0], ciclo);
                    if (anterior != null) {
                        anterior.observacoes.add(instante + " | REPARACAO_INICIO | chunk " + dados[1]);
                        anterior.limitesAmbiguos = true;
                        anterior.invalidar("pedido de reparação duplicado");
                        throw new IllegalArgumentException("pedido de reparação duplicado");
                    }
                } else if (tipo.equals("REPARACAO_STORE")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 4 || !REPLICA_ID.matcher(dados[2]).matches()
                            || !REPLICA_ID.matcher(dados[3]).matches()) throw new IllegalArgumentException();
                    CicloReparacao ciclo = observarEvento(ciclos, eventosSemInicio, dados[0], dados[1],
                            instante + " | STORE | chunk " + dados[1] + " | origem " + dados[2]
                                    + " | destino " + dados[3]);
                    if (ciclo.stores.putIfAbsent(dados[3],
                            new StoreReparacao(dados[2], dados[3], instante)) != null)
                        ciclo.invalidar("STORE duplicado para " + dados[3]);
                } else if (tipo.equals("REPARACAO_ACK")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 3 || !REPLICA_ID.matcher(dados[2]).matches())
                        throw new IllegalArgumentException();
                    CicloReparacao ciclo = observarEvento(ciclos, eventosSemInicio, dados[0], dados[1],
                            instante + " | ACK | chunk " + dados[1] + " | destino " + dados[2]);
                    if (!ciclo.stores.containsKey(dados[2])
                            || ciclo.acks.stream().anyMatch(a -> a.destino().equals(dados[2]))) {
                        ciclo.invalidar("ACK sem STORE correspondente ou duplicado para " + dados[2]);
                    } else {
                        ciclo.acks.add(new AckReparacao(dados[2], instante));
                    }
                } else if (tipo.equals("REPARACAO_FIM")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 3 || !Set.of("COMPLETA", "PARCIAL", "FALHADA", "INTERROMPIDA")
                            .contains(dados[2])) throw new IllegalArgumentException();
                    CicloReparacao ciclo = observarEvento(ciclos, eventosSemInicio, dados[0], dados[1],
                            instante + " | REPARACAO_FIM | chunk " + dados[1] + " | resultado " + dados[2]);
                    if (ciclo.fim != null) {
                        ciclo.invalidar("REPARACAO_FIM duplicado");
                        ciclo.limitesAmbiguos = true;
                    } else {
                        ciclo.fim = instante;
                        ciclo.resultado = dados[2];
                    }
                } else if (tipo.equals("REPARACAO")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 3 || !ID.matcher(dados[0]).matches()
                            || !REPLICA_ID.matcher(dados[2]).matches()) throw new IllegalArgumentException();
                    String chave = assinaturaReparacao(dados[0], dados[1], dados[2]);
                    reparacoesLegadas.merge(chave, 1, Integer::sum);
                }
            } catch (RuntimeException e) {
                evidenciaCompleta = false;
                avisos.add("Evento de reparação inválido na linha " + numeroEvento + ": " + e.getMessage());
            }
        }
        if (estadosMortaPendentes.values().stream().anyMatch(lista -> !lista.isEmpty())) {
            evidenciaCompleta = false;
            avisos.add("Transição para MORTA sem snapshot de chunks associado.");
        }

        Map<String, Integer> acksEstruturados = new HashMap<>();
        for (CicloReparacao ciclo : ciclos.values()) {
            if (eventosSemInicio.stream().anyMatch(e -> e.startsWith(ciclo.pedido + " | ")))
                ciclo.invalidar("evento observado antes de REPARACAO_INICIO");
            if (ciclo.fim == null || ciclo.fim.isBefore(ciclo.inicio)) {
                ciclo.invalidar("REPARACAO_FIM ausente ou anterior ao início");
                avisos.add("Ciclo de reparação sem fim válido: " + ciclo.pedido);
                evidenciaCompleta = false;
            }
            if ((("COMPLETA".equals(ciclo.resultado) || "PARCIAL".equals(ciclo.resultado))
                    && ciclo.acks.isEmpty())
                    || ("FALHADA".equals(ciclo.resultado) && !ciclo.acks.isEmpty())) {
                ciclo.invalidar("Resultado contraditório com os ACK");
                evidenciaCompleta = false;
                avisos.add("Resultado contraditório no ciclo de reparação: " + ciclo.pedido);
            }
            for (StoreReparacao store : ciclo.stores.values()) {
                if (store.instante().isBefore(ciclo.inicio)
                        || (ciclo.fim != null && store.instante().isAfter(ciclo.fim))) {
                    ciclo.invalidar("STORE fora do intervalo do ciclo: " + store.destino());
                    evidenciaCompleta = false;
                }
            }
            for (AckReparacao ack : ciclo.acks) {
                StoreReparacao store = ciclo.stores.get(ack.destino());
                if (store == null || ack.instante().isBefore(ciclo.inicio)
                        || (store != null && ack.instante().isBefore(store.instante()))
                        || (ciclo.fim != null && ack.instante().isAfter(ciclo.fim))) {
                    ciclo.invalidar("ACK fora da sequência temporal: " + ack.destino());
                    evidenciaCompleta = false;
                } else {
                    acksEstruturados.merge(
                            assinaturaReparacao(ciclo.chunkId, store.origem(), ack.destino()), 1, Integer::sum);
                }
            }
        }
        if (!acksEstruturados.equals(reparacoesLegadas)) {
            evidenciaCompleta = false;
            avisos.add("Eventos REPARACAO e REPARACAO_ACK não correspondem.");
            // Sem correspondência inequívoca, não confirmar os ciclos afetados.
            for (CicloReparacao ciclo : ciclos.values()) {
                for (AckReparacao ack : ciclo.acks) {
                    StoreReparacao store = ciclo.stores.get(ack.destino());
                    if (store == null) continue;
                    String assinatura = assinaturaReparacao(ciclo.chunkId, store.origem(), ack.destino());
                    if (!acksEstruturados.getOrDefault(assinatura, 0).equals(
                            reparacoesLegadas.getOrDefault(assinatura, 0))) {
                        ciclo.invalidar("ACK sem correspondência inequívoca com REPARACAO: " + ack.destino());
                    }
                }
            }
        }
        if (ciclos.values().stream().anyMatch(c -> !c.valido)) evidenciaCompleta = false;

        mortes.sort(Comparator.comparing(MorteReplica::instante).thenComparing(MorteReplica::replica));
        Map<String, List<FalhaAnalisada>> falhasPorReplica = new HashMap<>();
        for (FalhaInput entrada : entradasFalha) {
            falhasPorReplica.computeIfAbsent(entrada.replica(), k -> new ArrayList<>())
                    .add(new FalhaAnalisada(entrada));
        }
        Set<MorteReplica> mortesAssociadas = new HashSet<>();
        for (var grupo : falhasPorReplica.entrySet()) {
            List<FalhaAnalisada> falhas = grupo.getValue();
            falhas.sort(Comparator.comparing(f -> f.falha.instante()));
            List<MorteReplica> mortesReplica = mortes.stream()
                    .filter(m -> m.replica().equals(grupo.getKey())).toList();
            for (int i = 0; i < falhas.size(); i++) {
                FalhaAnalisada falha = falhas.get(i);
                Instant limite = i + 1 < falhas.size() ? falhas.get(i + 1).falha.instante() : Instant.MAX;
                List<MorteReplica> candidatas = mortesReplica.stream()
                        .filter(m -> !m.instante().isBefore(falha.falha.instante())
                                && m.instante().isBefore(limite))
                        .toList();
                if (candidatas.size() == 1 && mortesAssociadas.add(candidatas.get(0))) {
                    falha.morte = candidatas.get(0);
                    List<Instant> retornos = regressos.getOrDefault(grupo.getKey(), List.of()).stream()
                            .filter(r -> r.isAfter(falha.morte.instante()))
                            .sorted().toList();
                    if (!retornos.isEmpty()) falha.regresso = retornos.get(0);
                } else {
                    falha.avisos.add(candidatas.isEmpty()
                            ? "Não foi encontrada uma transição MORTA inequívoca."
                            : "Existem várias transições MORTA possíveis para esta falha.");
                    evidenciaCompleta = false;
                }
            }
        }
        if (mortes.stream().anyMatch(m -> !mortesAssociadas.contains(m))) {
            avisos.add("Há transições MORTA sem entrada correspondente em falhas.txt.");
            evidenciaCompleta = false;
        }

        for (CicloReparacao ciclo : ciclos.values()) {
            List<FalhaAnalisada> candidatas = falhasPorReplica.values().stream().flatMap(List::stream)
                    .filter(f -> f.morte != null && f.morte.chunks().contains(ciclo.chunkId)
                            && !ciclo.inicio.isBefore(f.morte.instante())
                            && (f.regresso == null || ciclo.inicio.isBefore(f.regresso)))
                    .toList();
            if (candidatas.size() == 1) {
                FalhaAnalisada falha = candidatas.get(0);
                falha.ciclos.add(ciclo);
                if (!ciclo.valido) {
                    falha.avisos.add("Ciclo de reparação incompleto ou contraditório: " + ciclo.pedido);
                    evidenciaCompleta = false;
                }
            } else if (candidatas.size() > 1) {
                for (FalhaAnalisada falha : candidatas)
                    falha.avisos.add("Ciclo " + ciclo.pedido + " pode pertencer a várias falhas.");
                evidenciaCompleta = false;
            }
        }

        List<ReparacaoPorFalha> resultados = new ArrayList<>();
        for (List<FalhaAnalisada> grupo : falhasPorReplica.values()) {
            for (FalhaAnalisada falha : grupo) {
                List<String> avisosFalha = new ArrayList<>(falha.avisos);
                Set<String> chunksReparados = new TreeSet<>();
                List<Instant> inicios = falha.ciclos.stream().map(c -> c.inicio).toList();
                List<Instant> acks = new ArrayList<>();
                for (CicloReparacao ciclo : falha.ciclos) {
                    if (ciclo.valido && !ciclo.acks.isEmpty()) {
                        chunksReparados.add(ciclo.chunkId);
                        ciclo.acks.forEach(a -> acks.add(a.instante()));
                    }
                }
                Optional<Instant> morta = Optional.ofNullable(falha.morte).map(MorteReplica::instante);
                Optional<Duration> deteccao = morta.map(t -> Duration.between(falha.falha.instante(), t));
                Optional<Instant> primeiroInicio = inicios.stream().min(Instant::compareTo);
                Optional<Duration> atraso = primeiroInicio.isPresent() && morta.isPresent()
                        ? Optional.of(Duration.between(morta.get(), primeiroInicio.get())) : Optional.empty();
                Optional<Instant> ultimoAck = acks.stream().max(Instant::compareTo);
                Optional<Duration> duracao = ultimoAck.isPresent() && primeiroInicio.isPresent()
                        ? Optional.of(Duration.between(primeiroInicio.get(), ultimoAck.get())) : Optional.empty();
                List<String> estadosCiclos = falha.ciclos.stream()
                        .sorted(Comparator.comparing(c -> c.inicio))
                        .map(c -> c.pedido + ":" + (!c.valido ? "INCONCLUSIVO" : c.resultado))
                        .toList();
                if (atraso.isPresent() && atraso.get().isNegative()) {
                    avisosFalha.add("Início de reparação anterior à deteção MORTA.");
                }
                if (duracao.isPresent() && duracao.get().isNegative()) {
                    avisosFalha.add("ACK anterior ao início da reparação.");
                }
                boolean conclusiva = evidenciaCompleta && falha.morte != null
                        && avisosFalha.isEmpty();
                resultados.add(new ReparacaoPorFalha(falha.falha.replica(), falha.falha.instante(),
                        morta, deteccao, primeiroInicio, atraso, ultimoAck, duracao,
                        chunksReparados, estadosCiclos, conclusiva, avisosFalha));
            }
        }
        resultados.sort(Comparator.comparing(ReparacaoPorFalha::instanteFalha)
                .thenComparing(ReparacaoPorFalha::replica));
        if (!falhasDisponiveis) {
            // A evidência observada é independente da atribuição a uma falha.
            List<CicloReparacao> ciclosOrdenados = ciclos.values().stream()
                    .sorted(Comparator.comparing((CicloReparacao c) -> c.inicio)
                            .thenComparing(c -> c.pedido)).toList();
            Set<String> chunksObservados = new TreeSet<>();
            avisos.add("Transições MORTA observadas (não representam o total de falhas): "
                    + transicoesObservadas.size());
            transicoesObservadas.stream().sorted(Comparator.comparing(TransicaoMorta::instante)
                    .thenComparing(TransicaoMorta::replica)).forEach(t ->
                    avisos.add("MORTA observada | réplica " + t.replica() + " | instante " + t.instante()));
            avisos.add("Ciclos de reparação observados: " + ciclosOrdenados.size());
            long ciclosCompletos = 0;
            for (CicloReparacao ciclo : ciclosOrdenados) {
                if (ciclo.valido && !ciclo.acks.isEmpty()) chunksObservados.add(ciclo.chunkId);
                if (ciclo.valido && "COMPLETA".equals(ciclo.resultado)) ciclosCompletos++;
                avisos.add("Ciclo observado " + ciclo.pedido + " | chunk " + ciclo.chunkId
                        + " | início " + ciclo.inicio + " | fim "
                        + (ciclo.fim == null ? "indisponível" : ciclo.fim)
                        + " | duração do ciclo " + duracao(ciclo.duracaoObservada())
                        + " | resultado observado " + (ciclo.resultado == null ? "indisponível" : ciclo.resultado)
                        + " | estado " + (ciclo.valido ? "VÁLIDO" : "INCONCLUSIVO")
                        + " | ACK observados " + ciclo.observacoes.stream()
                        .filter(o -> o.contains(" | ACK | ")).count()
                        + " | ACK correlacionados " + ciclo.acks.size()
                        + " | último ACK correlacionado " + ciclo.acks.stream().map(AckReparacao::instante)
                        .max(Instant::compareTo).map(Instant::toString).orElse("indisponível"));
                for (String observacao : ciclo.observacoes)
                    avisos.add("  Evidência observada " + ciclo.pedido + " | " + observacao);
                for (String problema : ciclo.problemas)
                    avisos.add("  Motivo " + ciclo.pedido + ": " + problema);
            }
            for (String evento : eventosSemInicio)
                avisos.add("Evidência INCONCLUSIVA sem início correspondente: " + evento);
            avisos.add("Ciclos completos confirmados: " + ciclosCompletos);
            avisos.add("Chunks distintos com ACK em ciclos válidos observados: " + chunksObservados.size());
            avisos.add("Tempo de deteção e atribuição/duração por falha: indisponível.");
        }
        boolean conclusiva = evidenciaCompleta && resultados.stream().allMatch(ReparacaoPorFalha::conclusiva);
        return new Reparacoes(resultados, conclusiva, avisos);
    }

    private static CicloReparacao observarEvento(Map<String, CicloReparacao> ciclos,
                                                 List<String> eventosSemInicio, String pedido,
                                                 String chunkId, String observacao) {
        if (!PEDIDO_REPARACAO.matcher(pedido).matches() || !ID.matcher(chunkId).matches())
            throw new IllegalArgumentException("pedido/chunk inválido");
        CicloReparacao ciclo = ciclos.get(pedido);
        if (ciclo == null) {
            eventosSemInicio.add(pedido + " | " + observacao);
            throw new IllegalArgumentException("evento sem REPARACAO_INICIO");
        }
        ciclo.observacoes.add(observacao);
        if (!ciclo.chunkId.equals(chunkId)) {
            ciclo.invalidar("chunk contraditório");
            throw new IllegalArgumentException("chunk contraditório");
        }
        return ciclo;
    }

    private static String assinaturaReparacao(String chunkId, String origem, String destino) {
        return chunkId + ";" + origem + ";" + destino;
    }

    public static String relatorioReparacoes(Reparacoes r) {
        StringBuilder out = new StringBuilder("=== 4. REPARAÇÕES ===\n");
        out.append("Análise: ").append(r.conclusiva() ? "CONCLUSIVA" : "INCONCLUSIVA").append('\n');
        for (ReparacaoPorFalha f : r.falhas()) {
            out.append("Réplica ").append(f.replica()).append(" | falha ").append(f.instanteFalha())
                    .append(" | MORTA ").append(f.instanteMorta().map(Instant::toString).orElse("indisponível"))
                    .append(" | deteção ").append(duracao(f.tempoDeteccao()))
                    .append(" | primeira reparação ").append(
                            f.primeiraReparacao().map(Instant::toString).orElse("indisponível"))
                    .append(" | atraso ").append(duracao(f.atrasoReparacao()))
                    .append(" | último ACK ").append(f.ultimoAck().map(Instant::toString).orElse("indisponível"))
                    .append(" | duração ").append(duracao(f.duracaoReparacoes()))
                    .append(" | chunks reparados ").append(f.chunksReparados().size())
                    .append(' ').append(f.chunksReparados())
                    .append(" | ciclos ").append(f.resultadosCiclos())
                    .append(" | ").append(f.conclusiva() ? "CONCLUSIVA" : "INCONCLUSIVA").append('\n');
            for (String aviso : f.avisos()) out.append("  AVISO: ").append(aviso).append('\n');
        }
        for (String aviso : r.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    private static String duracao(Optional<Duration> duracao) {
        return duracao.map(d -> d.toMillis() + " ms").orElse("indisponível");
    }

    private static final class TextoPesquisa {
        final byte[] bytes;
        final Set<Long> lsns = new TreeSet<>();

        TextoPesquisa(byte[] bytes) { this.bytes = bytes; }
    }

    private static final class NoAho {
        final Map<Byte, NoAho> seguinte = new HashMap<>();
        final List<TextoPesquisa> saidas = new ArrayList<>();
        NoAho falha;
    }

    public static ZeroKnowledge analisarZeroKnowledge(Path registosLog, List<Path> pastas) {
        if (registosLog == null || pastas == null || pastas.isEmpty())
            throw new IllegalArgumentException("Indicar registos.log e pelo menos uma pasta de réplica");
        List<String> avisos = new ArrayList<>();
        Map<String, TextoPesquisa> pesquisas = new HashMap<>();
        boolean[] completa = {true};
        Set<Long> lsns = new HashSet<>();
        int linhaNumero = 0;
        try (var reader = Files.newBufferedReader(registosLog, StandardCharsets.UTF_8)) {
            String linha;
            while ((linha = reader.readLine()) != null) {
                linhaNumero++;
                try {
                    String[] campos = linha.split(";", 5);
                    if (campos.length != 5) throw new IllegalArgumentException();
                    long lsn = Long.parseLong(campos[0]);
                    Long.parseLong(campos[1]);
                    if (lsn <= 0 || !lsns.add(lsn)) throw new IllegalArgumentException();
                    String texto = descodificarUtf8(Base64.getDecoder().decode(campos[4]));
                    adicionarPesquisas(campos[2], lsn, pesquisas);
                    adicionarPesquisas(campos[3], lsn, pesquisas);
                    adicionarPesquisas(texto, lsn, pesquisas);
                } catch (RuntimeException | CharacterCodingException e) {
                    completa[0] = false;
                    avisos.add("Registo de referência inválido na linha " + linhaNumero);
                }
            }
        } catch (IOException e) {
            completa[0] = false;
            avisos.add("registos.log indisponível: " + e.getMessage());
        }

        NoAho raiz = construirAho(pesquisas.values());
        List<ZeroKnowledgeOcorrencia> ocorrencias = new ArrayList<>();
        Set<String> replicas = new HashSet<>();
        for (Path pasta : pastas) {
            if (pasta == null) throw new IllegalArgumentException("Pasta de réplica não indicada");
            Path fileName = pasta.toAbsolutePath().normalize().getFileName();
            if (fileName == null || !fileName.toString().startsWith("dados-replica-"))
                throw new IllegalArgumentException("Nome de pasta de réplica inválido: " + pasta);
            String replica = fileName.toString().substring("dados-replica-".length());
            if (!REPLICA_ID.matcher(replica).matches() || !replicas.add(replica))
                throw new IllegalArgumentException("Identificador de réplica inválido ou duplicado: " + replica);
            List<Path> ficheiros;
            try (var paths = Files.walk(pasta)) {
                ficheiros = paths.sorted().toList();
            } catch (IOException | UncheckedIOException e) {
                completa[0] = false;
                avisos.add("Pasta de réplica não inspecionada: " + replica + " (" + e.getMessage() + ")");
                continue;
            }
            for (Path ficheiro : ficheiros) {
                if (ficheiro.equals(pasta) || Files.isDirectory(ficheiro, LinkOption.NOFOLLOW_LINKS)) continue;
                if (!Files.isRegularFile(ficheiro, LinkOption.NOFOLLOW_LINKS)) {
                    completa[0] = false;
                    avisos.add("Ficheiro não regular não inspecionado: " + ficheiro);
                    continue;
                }
                try (InputStream input = Files.newInputStream(ficheiro)) {
                    NoAho atual = raiz;
                    byte[] buffer = new byte[8192];
                    long offset = 0;
                    int lidos;
                    while ((lidos = input.read(buffer)) != -1) {
                        for (int i = 0; i < lidos; i++) {
                            byte b = buffer[i];
                            while (atual != raiz && !atual.seguinte.containsKey(b)) atual = atual.falha;
                            atual = atual.seguinte.getOrDefault(b, raiz);
                            for (TextoPesquisa pesquisa : atual.saidas) {
                                long inicio = offset - pesquisa.bytes.length + 1;
                                if (inicio >= 0) {
                                    ocorrencias.add(new ZeroKnowledgeOcorrencia(replica,
                                            ficheiro.toString(), inicio, List.copyOf(pesquisa.lsns)));
                                }
                            }
                            offset++;
                        }
                    }
                } catch (IOException e) {
                    completa[0] = false;
                    avisos.add("Ficheiro da réplica não legível: " + ficheiro + " (" + e.getMessage() + ")");
                }
            }
        }
        ocorrencias.sort(Comparator.comparing(ZeroKnowledgeOcorrencia::replica)
                .thenComparing(ZeroKnowledgeOcorrencia::ficheiro)
                .thenComparingLong(ZeroKnowledgeOcorrencia::offsetBytes));
        return new ZeroKnowledge(pesquisas.size(), ocorrencias, completa[0], avisos);
    }

    private static String descodificarUtf8(byte[] bytes) throws CharacterCodingException {
        return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes)).toString();
    }

    private static void adicionarPesquisas(String texto, long lsn, Map<String, TextoPesquisa> pesquisas) {
        int[] pontos = texto.codePoints().toArray();
        for (int inicio = 0; inicio + 9 <= pontos.length; inicio++) {
            byte[] bytes = new String(pontos, inicio, 9).getBytes(StandardCharsets.UTF_8);
            String chave = Base64.getEncoder().encodeToString(bytes);
            TextoPesquisa pesquisa = pesquisas.computeIfAbsent(chave, ignorado -> new TextoPesquisa(bytes));
            pesquisa.lsns.add(lsn);
        }
    }

    private static NoAho construirAho(Iterable<TextoPesquisa> pesquisas) {
        NoAho raiz = new NoAho();
        raiz.falha = raiz;
        for (TextoPesquisa pesquisa : pesquisas) {
            NoAho atual = raiz;
            for (byte b : pesquisa.bytes)
                atual = atual.seguinte.computeIfAbsent(b, ignorado -> new NoAho());
            atual.saidas.add(pesquisa);
        }
        Queue<NoAho> fila = new ArrayDeque<>();
        for (NoAho filho : raiz.seguinte.values()) {
            filho.falha = raiz;
            fila.add(filho);
        }
        while (!fila.isEmpty()) {
            NoAho atual = fila.remove();
            for (var transicao : atual.seguinte.entrySet()) {
                byte b = transicao.getKey();
                NoAho filho = transicao.getValue();
                NoAho falha = atual.falha;
                while (falha != raiz && !falha.seguinte.containsKey(b)) falha = falha.falha;
                NoAho destino = falha.seguinte.getOrDefault(b, raiz);
                filho.falha = destino == filho ? raiz : destino;
                filho.saidas.addAll(filho.falha.saidas);
                fila.add(filho);
            }
        }
        return raiz;
    }

    public static String relatorioZeroKnowledge(ZeroKnowledge r) {
        StringBuilder out = new StringBuilder("=== 5. ZERO-KNOWLEDGE ===\n");
        out.append("Análise: ").append(r.conclusiva() ? "COMPLETA" : "INCONCLUSIVA").append('\n')
                .append("Sequências distintas pesquisadas (9 code points): ")
                .append(r.sequenciasPesquisadas()).append('\n')
                .append("Ocorrências observadas: ").append(r.ocorrencias().size()).append('\n');
        for (ZeroKnowledgeOcorrencia o : r.ocorrencias())
            out.append("Réplica ").append(o.replica()).append(" | ").append(o.ficheiro())
                    .append(" | byte ").append(o.offsetBytes())
                    .append(" | LSN ").append(o.lsnReferencias()).append('\n');
        out.append("Verificação empírica de sequências UTF-8 exatas; não é uma prova criptográfica.\n");
        if (r.ocorrencias().isEmpty() && r.conclusiva())
            out.append("Zero ocorrências observadas nas sequências pesquisadas.\n");
        for (String aviso : r.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    private static final class ContagemIntegridade {
        long integridade;
        long posseFalhou;
        long respostasIncorretas;
        long timeouts;
        long motivosDesconhecidos;
        final Set<String> chunks = new TreeSet<>();

        IntegridadeReplica resultado(String replica) {
            return new IntegridadeReplica(replica, integridade, posseFalhou,
                    respostasIncorretas, timeouts, motivosDesconhecidos, chunks);
        }
    }

    public static Integridade analisarIntegridade(Path pastaLider) {
        if (pastaLider == null) throw new IllegalArgumentException("Indicar a pasta do líder");
        List<String> avisos = new ArrayList<>();
        Map<String, ContagemIntegridade> contagens = new TreeMap<>();
        Set<String> integridadesVistas = new HashSet<>();
        Map<String, String> possesVistas = new HashMap<>();
        boolean completa = true;
        long eventosRelevantes = 0;
        List<String> linhas;
        try {
            linhas = Files.readAllLines(pastaLider.resolve("eventos-lider.txt"), StandardCharsets.UTF_8);
        } catch (IOException e) {
            return new Integridade(List.of(), false,
                    List.of("Eventos do líder indisponíveis: " + e.getMessage()));
        }

        int numero = 0;
        for (String linha : linhas) {
            numero++;
            String[] campos = linha.split(";", 3);
            try {
                if (campos.length != 3) throw new IllegalArgumentException();
                Instant.parse(campos[0]);
            } catch (RuntimeException e) {
                completa = false;
                avisos.add("Evento do líder inválido na linha " + numero);
                continue;
            }
            String tipo = campos[1];
            String detalhe = campos[2];
            if (!tipo.equals("INTEGRIDADE") && !tipo.equals("POSSE_FALHOU")) continue;
            eventosRelevantes++;
            try {
                if (tipo.equals("INTEGRIDADE")) {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 2 || !ID.matcher(dados[0]).matches()
                            || !REPLICA_ID.matcher(dados[1]).matches())
                        throw new IllegalArgumentException();
                    if (!integridadesVistas.add(linha)) continue;
                    ContagemIntegridade c = contagens.computeIfAbsent(dados[1], k -> new ContagemIntegridade());
                    c.integridade++;
                    c.chunks.add(dados[0]);
                } else {
                    String[] dados = detalhe.split(";", -1);
                    if (dados.length != 5 || !PEDIDO_REPARACAO.matcher(dados[0]).matches()
                            || !REPLICA_ID.matcher(dados[1]).matches()
                            || !ID.matcher(dados[2]).matches() || Long.parseLong(dados[3]) <= 0)
                        throw new IllegalArgumentException();
                    String assinatura = String.join(";", dados);
                    String anterior = possesVistas.putIfAbsent(dados[0], assinatura);
                    if (anterior != null) {
                        if (!anterior.equals(assinatura)) {
                            completa = false;
                            avisos.add("Pedido POSSE contraditório: " + dados[0]);
                        }
                        continue;
                    }
                    ContagemIntegridade c = contagens.computeIfAbsent(dados[1], k -> new ContagemIntegridade());
                    c.posseFalhou++;
                    c.chunks.add(dados[2]);
                    if (dados[4].equals("TIMEOUT")) c.timeouts++;
                    else if (dados[4].equals("INCORRETA")) c.respostasIncorretas++;
                    else {
                        c.motivosDesconhecidos++;
                        completa = false;
                        avisos.add("Resultado POSSE não reconhecido no pedido " + dados[0] + ": " + dados[4]);
                    }
                }
            } catch (RuntimeException e) {
                completa = false;
                avisos.add("Evento " + tipo + " inválido na linha " + numero);
            }
        }
        if (eventosRelevantes == 0) {
            completa = false;
            avisos.add("Nenhum evento de integridade observado; zero não prova ausência de falhas.");
        }
        List<IntegridadeReplica> resultado = contagens.entrySet().stream()
                .map(e -> e.getValue().resultado(e.getKey())).toList();
        return new Integridade(resultado, completa, avisos);
    }

    public static String relatorioIntegridade(Integridade r) {
        StringBuilder out = new StringBuilder("=== 6. INTEGRIDADE ===\n");
        out.append("Análise: ").append(r.evidenciaCompleta() ? "CONCLUSIVA (eventos observados)" : "INCONCLUSIVA").append('\n');
        out.append("Eventos legíveis e interpretáveis: ")
                .append(r.evidenciaCompleta() ? "SIM" : "NÃO / INCONCLUSIVO").append('\n');
        out.append("Réplica | INTEGRIDADE | POSSE_FALHOU | resposta incorreta | timeout | motivo desconhecido | chunks\n");
        for (IntegridadeReplica replica : r.replicas()) {
            out.append(replica.replica()).append(" | ").append(replica.eventosIntegridade())
                    .append(" | ").append(replica.eventosPosseFalhou())
                    .append(" | ").append(replica.respostasIncorretas())
                    .append(" | ").append(replica.timeouts())
                    .append(" | ").append(replica.motivosDesconhecidos())
                    .append(" | ").append(replica.chunksDistintos()).append('\n');
        }
        out.append("Contagens descrevem eventos observados, não provam ausência de eventos não registados.\n");
        for (String aviso : r.avisos()) out.append("AVISO: ").append(aviso).append('\n');
        return out.toString();
    }

    private static String valor(OptionalLong valor) {
        return valor.isPresent() ? Long.toString(valor.getAsLong()) : "indisponível";
    }

    /** Interfaces isoladas de análise; não alteram ficheiros. */
    public static void main(String[] args) {
        if (args.length == 0 || (!args[0].equals("--durabilidade")
                && !args[0].equals("--replicacao"))) {
            try {
                CliCompleta cli = interpretarCliCompleta(args);
                executarCliCompleta(cli);
            } catch (IllegalArgumentException e) {
                System.err.println("Argumentos inválidos: " + e.getMessage());
                System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            }
            return;
        }
        if (args.length > 0 && args[0].equals("--replicacao")) {
            if (args.length < 4) {
                System.err.println("Uso: ArquivoCheck --replicacao <catalogo.txt> <R> <pastaReplica>...");
                return;
            }
            try {
                List<Path> pastas = new ArrayList<>();
                for (int i = 3; i < args.length; i++) pastas.add(Path.of(args[i]));
                System.out.print(relatorioReplicacao(analisarReplicacao(Path.of(args[1]), pastas,
                        Integer.parseInt(args[2]))));
            } catch (IOException | IllegalArgumentException e) {
                System.err.println("Replicação INCONCLUSIVA: " + e.getMessage());
            }
            return;
        }
        if ((args.length != 4 && args.length != 5) || !args[0].equals("--durabilidade")
                || (args.length == 5 && !args[4].equals("--eventos-completos"))) {
            System.err.println("Uso: ArquivoCheck --durabilidade <logReferencia> <logFinal> <eventosReferencia> [--eventos-completos]");
            return;
        }
        System.out.print(relatorioDurabilidade(analisarDurabilidade(Path.of(args[1]),
                Path.of(args[2]), Path.of(args[3]), args.length == 5)));
    }

    /** Argumentos do modo completo, sem abrir nem alterar ficheiros. */
    record CliCompleta(Path lider, List<Path> replicas, Path falhas) {
        CliCompleta {
            replicas = List.copyOf(replicas);
        }
    }

    static CliCompleta interpretarCliCompleta(String[] args) {
        if (args.length < 2) {
            throw new IllegalArgumentException("Indicar a pasta do líder e pelo menos uma réplica");
        }
        List<Path> caminhos = new ArrayList<>();
        for (String arg : args) {
            if (arg.isBlank() || arg.startsWith("--")) {
                throw new IllegalArgumentException("Argumento vazio ou opção desconhecida: " + arg);
            }
            caminhos.add(Path.of(arg));
        }
        int fim = caminhos.size();
        Path ultimo = caminhos.get(fim - 1);
        Path falhas = nomeFalhas(ultimo) ? ultimo : null;
        if (falhas != null) fim--;
        if (fim < 2) {
            throw new IllegalArgumentException("Indicar pelo menos uma pasta de réplica");
        }
        for (int i = 1; i < fim; i++) {
            if (nomeFalhas(caminhos.get(i))) {
                throw new IllegalArgumentException("falhas.txt só pode ser o último argumento");
            }
        }
        return new CliCompleta(caminhos.get(0), caminhos.subList(1, fim), falhas);
    }

    private static boolean nomeFalhas(Path caminho) {
        return caminho.getFileName() != null
                && caminho.getFileName().toString().equalsIgnoreCase("falhas.txt");
    }

    @FunctionalInterface
    private interface SeccaoRelatorio {
        String gerar() throws IOException;
    }

    private static void imprimirSeccao(String titulo, SeccaoRelatorio seccao) {
        try {
            System.out.print(seccao.gerar());
        } catch (IOException | UncheckedIOException | IllegalArgumentException | SecurityException e) {
            System.out.println(titulo);
            System.out.println("Análise: INCONCLUSIVA");
            System.out.println("AVISO: " + e.getMessage());
        }
    }

    private static int fatorRCli() {
        String valor = System.getProperty("tpf.r");
        if (valor == null || valor.isBlank())
            throw new IllegalArgumentException("R efetivo indisponível; indicar -Dtpf.r=<valor>.");
        int r;
        try { r = Integer.parseInt(valor.trim()); }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException("Propriedade tpf.r inválida: " + valor, e);
        }
        if (r <= 0) throw new IllegalArgumentException("R deve ser positivo.");
        return r;
    }

    private static void executarCliCompleta(CliCompleta cli) {
        Path lider = cli.lider();
        Path referencia = lider.resolve("registos-referencia.log");
        Path eventosReferencia = lider.resolve("eventos-referencia.txt");
        imprimirSeccao("=== 1. DURABILIDADE ===", () -> relatorioDurabilidade(
                analisarDurabilidade(referencia, lider.resolve("registos.log"), eventosReferencia,
                        Boolean.getBoolean("tpf.arquivocheck.eventos-completos"))));
        imprimirSeccao("=== 2. REPLICAÇÃO FINAL ===", () -> relatorioReplicacao(
                analisarReplicacao(lider.resolve("catalogo.txt"), cli.replicas(), fatorRCli())));
        imprimirSeccao("=== 3. OCUPAÇÃO ===", () -> relatorioOcupacao(
                analisarOcupacao(cli.replicas())));
        imprimirSeccao("=== 4. REPARAÇÕES ===", () -> relatorioReparacoes(
                analisarReparacoes(lider, cli.falhas())));
        imprimirSeccao("=== 5. ZERO-KNOWLEDGE ===", () -> relatorioZeroKnowledge(
                analisarZeroKnowledge(referencia, cli.replicas())));
        imprimirSeccao("=== 6. INTEGRIDADE ===", () -> relatorioIntegridade(
                analisarIntegridade(lider)));
    }
}
