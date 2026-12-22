package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.InteractionHook;
import net.dv8tion.jda.api.utils.FileUpload;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.HashSet;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

public class LeaderBot extends ListenerAdapter implements AutoCloseable {

    static final int TAMANHO_TEXTO_RAJADA = 400;

    private final Path pastaSelados;
    private final int chunkMaxBytes;
    private final int padBytes;
    private final long selagemMs;
    private final ChunkCrypto crypto;
    // Nesta etapa, o modo de recuperacao permanece fechado a escritas.
    // A transicao para NORMAL sera integrada com o commit da recuperacao total.
    private enum EstadoArranque { NORMAL, RECUPERACAO }
    static final String MARCADOR_RECUPERACAO = "recuperacao-pendente.txt";
    private volatile EstadoArranque estadoArranque;
    private final Path pastaBase;
    private final boolean iniciarAutomaticamente;
    private final Object lockFinalizacaoRecuperacao = new Object();
    private final java.util.concurrent.ExecutorService executorRecuperacao = Executors.newSingleThreadExecutor();
    private final Path pastaPreparacao;
    private volatile FileChannel log;
    private final BufferedWriter eventos;
    private final ScheduledExecutorService temporizador = Executors.newSingleThreadScheduledExecutor();
    private final Settings settings = Settings.load();
    // R e uma configuracao em memoria; os restantes parametros permanecem imutaveis.
    private volatile int fatorReplicacao = settings.replicationFactor();
    private final Set<String> reparacoesEmCurso = new HashSet<>(); // monitor do lider
    // Sem fila ilimitada: uma interacao aceite obtem resposta ou erro de ocupacao.
    private final java.util.concurrent.ExecutorService executorDiscord =
            new java.util.concurrent.ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS,
                    new java.util.concurrent.SynchronousQueue<>());
    private final ReplicaRegistry replicas;
    private volatile ChunkCatalog catalogo;
    private volatile DesafiosPosse desafios;
    private volatile Manifestos manifestos;
    // Exclusivo dos emissores de manifestos. Nunca adquirido sob o monitor do lider.
    private final Object lockManifestos = new Object();
    private long revisaoDistribuida = -1;
    private boolean distribuicaoIncompleta = true;
    private long ultimaDistribuicaoNanos;
    private Map<String, Long> destinosDistribuidos = Map.of();
    private final PubSubHub hub;
    private final Reconciler reconciler;
    private volatile Recovery recovery;
    private volatile RecolhaManifestos recolhaManifestos;
    private volatile PreparacaoRecuperacao preparacaoRecuperacao;
    private final Object lockPreparacaoRecuperacao = new Object();
    private final java.util.concurrent.ExecutorService replicacoesIniciais =
            Executors.newCachedThreadPool();
    private final Object lockEncerramento = new Object();
    private volatile boolean encerrando;
    private boolean encerrado;

    // Somente desafios pertencentes a uma ronda; os outros mantem o timeout anterior.
    private static final class PosseRonda {
        String pedido;
        ReplicaRegistry.PossePendente pendente;
        final CompletableFuture<Void> conclusao = new CompletableFuture<>();
    }
    private final Map<String, PosseRonda> possesDaRonda = new java.util.HashMap<>();

    private long ultimoLsn;
    private Chunk chunkAberto = new Chunk();
    private long geracao;



    public LeaderBot(Path pasta) throws IOException, GeneralSecurityException {
        this(pasta, Wire.CHUNK_MAX_BYTES, Wire.PAD_BYTES, Wire.SELAGEM_MS);
    }

    public LeaderBot(Path pasta, int chunkMaxBytes,
                     int padBytes, long selagemMs)
            throws IOException, GeneralSecurityException {

        this(pasta, chunkMaxBytes, padBytes, selagemMs, true);
    }

    // Modo interno explicito para testes isolados.
    LeaderBot(Path pasta, int chunkMaxBytes, int padBytes,
              long selagemMs, boolean iniciarReconciliador)
            throws IOException, GeneralSecurityException {
        this(pasta, chunkMaxBytes, padBytes, selagemMs,
                prepararArranque(pasta, null, null), iniciarReconciliador);
    }

    LeaderBot(Path pasta, int chunkMaxBytes,
              int padBytes, long selagemMs,
              DesafiosPosse desafios)
            throws IOException, GeneralSecurityException {

        this(pasta, chunkMaxBytes, padBytes, selagemMs,
                prepararArranque(pasta, desafios, null), false);
    }

    LeaderBot(Path pasta, int chunkMaxBytes,
              int padBytes, long selagemMs,
              DesafiosPosse desafios,
              ChunkCatalog catalogo)
            throws IOException, GeneralSecurityException {
        this(pasta, chunkMaxBytes, padBytes, selagemMs,
                desafios, catalogo, false);
    }

    LeaderBot(Path pasta, int chunkMaxBytes, int padBytes,
              long selagemMs, DesafiosPosse desafios,
              ChunkCatalog catalogo, boolean iniciarReconciliador)
            throws IOException, GeneralSecurityException {
        this(pasta, chunkMaxBytes, padBytes, selagemMs,
                prepararArranque(pasta, desafios, catalogo), iniciarReconciliador);
    }

    private record Arranque(EstadoArranque estado, Path preparacao,
                            DesafiosPosse desafios, ChunkCatalog catalogo,
                            CommitRecuperacao.Dados retoma) { }

    // Avaliado antes de criar/carregar o catalogo, abrir o log ou arrancar tarefas.
    private static Arranque prepararArranque(Path pasta, DesafiosPosse desafios,
                                             ChunkCatalog catalogo) throws IOException {
        FalhasDeliberadas.validar();
        Path chave = pasta.resolve("master.key");
        boolean marcador = Files.exists(pasta.resolve(MARCADOR_RECUPERACAO));
        CommitRecuperacao.Dados retoma = null;
        if (marcador && Files.isRegularFile(chave) && Files.size(chave) == 32) {
            try {
                var dados = CommitRecuperacao.ler(pasta);
                CommitRecuperacao.instalar(pasta, dados);
                retoma = dados;
            } catch (IOException | RuntimeException erro) {
                // Marcador incompleto/corrompido: nunca mascarar a recuperacao.
                System.err.println("Retoma de recuperacao pendente: " + erro);
            }
        }
        boolean recuperar = (marcador && retoma == null) || (Files.exists(chave)
                && !Files.exists(pasta.resolve("catalogo.txt")));
        if (recuperar) {
            if (!Files.isRegularFile(chave))
                throw new IOException("Recuperacao pendente sem master.key");
            // Nao carregar catalogo/versao/desafios possivelmente meio instalados.
            // Este diretorio e exclusivo deste arranque; nao e o marcador de commit.
            Path preparacao = Files.createTempDirectory(pasta, "recuperacao-arranque-");
            return new Arranque(EstadoArranque.RECUPERACAO, preparacao,
                    new DesafiosPosse(preparacao), new ChunkCatalog(preparacao), null);
        }
        return new Arranque(EstadoArranque.NORMAL, null,
                desafios == null || retoma != null ? new DesafiosPosse(pasta) : desafios,
                catalogo == null || retoma != null ? new ChunkCatalog(pasta) : catalogo, retoma);
    }

    private LeaderBot(Path pasta, int chunkMaxBytes, int padBytes,
                      long selagemMs, Arranque arranque, boolean iniciarReconciliador)
            throws IOException, GeneralSecurityException {
        this.estadoArranque = arranque.estado();
        this.pastaBase = pasta;
        this.iniciarAutomaticamente = iniciarReconciliador;
        this.pastaPreparacao = arranque.preparacao();
        ChunkCatalog catalogo = arranque.catalogo();
        DesafiosPosse desafios = arranque.desafios();
        this.chunkMaxBytes = chunkMaxBytes;
        this.padBytes = padBytes;
        this.selagemMs = selagemMs;
        this.pastaSelados = pasta.resolve("selados");
        if (!emRecuperacao()) Files.createDirectories(pastaSelados);

        // Uma instalacao nova de producao deve ter catalogo vazio persistido
        // antes de gerar a chave: reiniciar sem selar chunks nao e uma perda de disco.
        if (!emRecuperacao() && iniciarReconciliador
                && !Files.exists(pasta.resolve("master.key"))
                && !Files.exists(pasta.resolve("catalogo.txt"))) {
            catalogo.deManifesto(catalogo.paraManifesto());
        }
        this.crypto = new ChunkCrypto(ChunkCrypto.carregarOuGerarMasterKey(pasta.resolve("master.key")));
        this.manifestos = new Manifestos(emRecuperacao() ? pastaPreparacao : pasta, crypto);

        Path ficheiroLog = pasta.resolve("registos.log");
        if (!emRecuperacao() && Files.exists(ficheiroLog)) {
            List<String> linhas = Files.readAllLines(ficheiroLog, StandardCharsets.UTF_8);
            if (!linhas.isEmpty()) {
                ultimoLsn = Registo.daLinhaLog(linhas.get(linhas.size() - 1)).lsn();
            }
        }
        this.log = emRecuperacao() ? null : FileChannel.open(ficheiroLog,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        this.eventos = Files.newBufferedWriter(pasta.resolve("eventos-lider.txt"), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        this.replicas = new ReplicaRegistry(pasta);
        this.catalogo =
                java.util.Objects.requireNonNull(catalogo);
        this.desafios = java.util.Objects.requireNonNull(desafios);
        this.desafios.validarEstado();
        this.hub = new PubSubHub(
                settings.port(),
                replicas,
                replicas::novaSessao,
                this::mensagemReplica);
        this.recovery = criarRecovery(catalogo, null);
        this.reconciler = new Reconciler(Wire.RECONCILIACAO_MS,
                () -> repararRonda(Wire.REPARACOES_POR_RONDA),
                this::removerExcedentesRonda, this::desafiarPosseRonda,
                this::publicarManifesto, (etapa, erro) -> {
            try { evento("RECONCILIACAO_ERRO", etapa + ";" + erro); }
            catch (IOException e) { System.err.println("Reconciler: " + e); }
        });
        if (arranque.retoma() != null) {
            evento("RECUPERADO", arranque.retoma().evento());
            CommitRecuperacao.concluir(pasta);
        }
        if (emRecuperacao()) evento("RECUPERACAO_PENDENTE", "aguarda_manifesto_validado");
        // So publicar callbacks/tarefas depois de inicializar todos os atributos.
        this.hub.start();
        temporizador.scheduleAtFixedRate(this::monitorizarReplicas, settings.hbMs(), settings.hbMs(),
                TimeUnit.MILLISECONDS);
        if (iniciarReconciliador && !emRecuperacao()) {
            reconciler.iniciar();
        } else if (iniciarReconciliador && !Files.exists(pasta.resolve(MARCADOR_RECUPERACAO))) {
            // Um marcador existente pertence a um commit anterior, nao a uma nova recolha.
            iniciarRecolhaManifestos(TimeUnit.MILLISECONDS.toNanos(Wire.ESPERA_MANIFESTO_MS), System::nanoTime);
            temporizador.schedule(this::continuarRecolhaManifestos, 0, TimeUnit.MILLISECONDS);
        }
    }

    private Recovery criarRecovery(ChunkCatalog origem, DesafiosPosse novosDesafios) {
        return new Recovery(origem, new Recovery.Transporte() {
            public List<String> fontes(ChunkCatalog.Snapshot chunk) { return fontesRecuperacao(chunk); }
            public Recovery.Resposta fetch(String chunkId, String replica) throws IOException, InterruptedException {
                FetchResultado resultado = obterDadosRemotos(chunkId, replica, true);
                if (resultado == null) return null;
                DadosReparacao dados = resultado.dados();
                ChunkCrypto.Sealed selado = dados == null ? null : new ChunkCrypto.Sealed(chunkId,
                        dados.versaoChave(), dados.salt(), dados.nonce(), dados.dados());
                return new Recovery.Resposta(resultado.claro(), resultado.integridade(), selado);
            }
            public void chunkRecuperado(ChunkCrypto.Sealed selado) throws IOException {
                if (novosDesafios != null) {
                    try { novosDesafios.gerar(selado); }
                    catch (Exception e) { if (e instanceof IOException io) throw io; throw new IOException("Desafios de recuperacao", e); }
                }
            }
            public void evento(String tipo, String detalhe) throws IOException, InterruptedException {
                synchronized (LeaderBot.this) {
                    verificarAtivo();
                    LeaderBot.this.evento(tipo, detalhe);
                }
            }
            public void verificarAtivo() throws InterruptedException {
                if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException("Recuperacao interrompida");
            }
        });
    }

    public boolean emRecuperacao() { return estadoArranque == EstadoArranque.RECUPERACAO; }

    private void exigirModoNormal() throws IOException {
        if (emRecuperacao()) throw new IOException("Lider em RECUPERACAO: arquivo indisponivel");
    }

    public synchronized Registo registar(String autor, String canal, String texto)
            throws IOException, GeneralSecurityException {
        exigirModoNormal();
        if (encerrando) throw new IOException("Lider em encerramento");
        Registo r = new Registo(ultimoLsn + 1, System.currentTimeMillis(), autor, canal, texto);
        log.write(ByteBuffer.wrap((r.paraLinhaLog() + "\n").getBytes(StandardCharsets.UTF_8)));
        log.force(true);
        ultimoLsn = r.lsn();
        evento("REGISTO", "lsn=" + r.lsn() + ",autor=" + autor + ",canal=" + canal);

        boolean primeiro = chunkAberto.vazio();
        chunkAberto.adicionar(r);
        if (primeiro) {
            long geracaoDoChunk = geracao;
            temporizador.schedule(() -> selarPorTempo(geracaoDoChunk), selagemMs, TimeUnit.MILLISECONDS);
        }
        if (chunkAberto.tamanho() >= chunkMaxBytes) {
            selar("tamanho");
        }
        return r;
    }

    private record DadosReparacao(
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados) {
    }

    private record FetchResultado(DadosReparacao dados, byte[] claro, boolean integridade) { }

    private record FetchPendente(
            String replica,
            long sessionId,
            String chunkId,
            long geracao,
            long expiraEm,
            boolean recuperacao,
            CompletableFuture<FetchResultado> resposta) {
    }

    private record ChaveReparacao(
            String chunkId,
            String replica) {
    }

    private record StoreReparacao(
            long sessionId,
            long tamanho,
            long expiraEm,
            CompletableFuture<Boolean> resposta,
            boolean inicial,
            String origem,
            String pedidoReparacao) {
    }

    private final Map<String, FetchPendente> pedidosFetch =
            new ConcurrentHashMap<>();

    private final Map<ChaveReparacao, StoreReparacao>
            storesReparacao = new ConcurrentHashMap<>();

    private final Map<ChaveReparacao, Long> sessoesStoreTentadas = new ConcurrentHashMap<>();

    // Protecao conservadora contra inventarios anteriores ao DELETE.
    // Apenas um inventario dirigido posterior, na mesma sessao, pode resolver a cerca.
    private record CercaDelete(long sessao, boolean ambigua, String pedidoInventario) {}
    private final Map<ChaveReparacao, CercaDelete> cercasDelete = new java.util.HashMap<>();

    private final Set<String> chunksEmReplicacao =
            ConcurrentHashMap.newKeySet();

    private synchronized void selarPorTempo(long geracaoDoChunk) {

        if (emRecuperacao() || encerrando || geracaoDoChunk != geracao) {
            return;
        }
        try {
            selar("tempo");
        } catch (IOException | GeneralSecurityException e) {
            System.err.println("Erro ao selar o chunk: " + e);
        }
    }

    private void selar(String motivo) throws IOException, GeneralSecurityException {
        exigirModoNormal();
        if (chunkAberto.vazio())
            return;
        int paddingEfetivo =
                Math.max(padBytes, Wire.DESAFIO_BYTES);

        byte[] claro =
                chunkAberto.serializar(paddingEfetivo);

        ChunkCrypto.Sealed selado = crypto.seal(claro);

        selado.gravar(pastaSelados);

        desafios.gerar(selado);
        catalogo.add(selado.id(), chunkAberto.lsnDe(), chunkAberto.lsnAte(), selado.ciphertext().length);
        evento("SELADO", "chunkId=" + selado.id() + ",lsn=" + chunkAberto.lsnDe() + "-" + chunkAberto.lsnAte()
                + ",tamanho=" + claro.length + ",motivo=" + motivo);
        replicacoesIniciais.submit(() -> {
            try {
                replicar(selado);
            } catch (IOException ex) {
                System.err.println("Erro na replicacao: " + ex);
            }
        });
        chunkAberto = new Chunk();
        geracao++;
    }

    public void rajada(int n, long intervaloMs, String autor, String canal)
            throws IOException, GeneralSecurityException, InterruptedException {
        for (int i = 1; i <= n; i++) {
            String prefixo = "rajada " + i + "/" + n + " ";
            registar(autor, canal, prefixo + "x".repeat(TAMANHO_TEXTO_RAJADA - prefixo.length()));
            if (intervaloMs > 0) {
                Thread.sleep(intervaloMs);
            }
        }
    }

    private synchronized void evento(String tipo, String detalhe) throws IOException {
        evento(Instant.now(), tipo, detalhe);
    }

    private synchronized void evento(Instant instante, String tipo, String detalhe) throws IOException {
        String linha = instante + ";" + tipo + ";" + detalhe;
        System.out.println(linha);
        eventos.write(linha);
        eventos.newLine();
        eventos.flush();
    }

    void iniciarReconciliador() {
        if (!emRecuperacao() && !encerrando) reconciler.iniciar();
    }
    boolean reconciliadorIniciado() { return reconciler.iniciado(); }
    int agendamentosReconciliador() { return reconciler.agendamentos(); }
    boolean aguardarHubIniciado(long prazo, TimeUnit unidade) throws InterruptedException {
        return hub.aguardarInicio(prazo, unidade);
    }
    boolean rondaReconciliacao() { return !emRecuperacao() && reconciler.ronda(); }
    int portaHubParaTeste() { return hub.getPort(); }
    void pararReconciliador() throws IOException { reconciler.close(); }

    @Override
    public void close() throws IOException {
        // Apenas este lock serializa fechos; nenhum callback precisa dele.
        synchronized (lockEncerramento) {
            synchronized (this) {
                if (encerrado) return;
                encerrando = true;
                // Desbloquear apenas FETCH externos de leitura; as rondas limpam os seus no finally.
                pedidosFetch.entrySet().removeIf(e -> {
                    if (!e.getValue().recuperacao()) return false;
                    e.getValue().resposta().completeExceptionally(new InterruptedException("Lider em encerramento"));
                    return true;
                });
            }
            // Cancelar primeiro a ronda, mantendo o hub e os callbacks disponiveis.
            reconciler.close();
            executorRecuperacao.shutdownNow();
            aguardarExecutor(executorRecuperacao, "recuperacao total");
            executorDiscord.shutdownNow();
            aguardarExecutor(executorDiscord, "recuperacao Discord");
            // Uma chamada manual tambem tem de concluir antes de fechar os recursos.
            synchronized (lockFinalizacaoRecuperacao) { /* barreira de encerramento */ }
            replicacoesIniciais.shutdownNow();
            aguardarExecutor(replicacoesIniciais, "replicacoes iniciais");
            temporizador.shutdownNow();
            aguardarExecutor(temporizador, "temporizador");
            // Cancelar desafios manuais ainda pendentes, so no fecho integral.
            replicas.cancelarTodasPosses();
            try {
                hub.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Fecho do hub interrompido", e);
            }
            synchronized (this) {
                try { if (log != null) log.close(); }
                finally { eventos.close(); }
                encerrado = true;
            }
        }
    }

    private static void aguardarExecutor(java.util.concurrent.ExecutorService executor,
                                         String nome) throws IOException {
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS))
                throw new IOException("Executor ainda ativo: " + nome);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Encerramento interrompido: " + nome, error);
        }
    }

    private void monitorizarReplicas() {
        monitorizarReplicas(System.currentTimeMillis());
        if (!encerrando) hub.sondarRtt(TimeUnit.MILLISECONDS.toNanos(settings.ackTimeoutMs()));
    }

    synchronized void monitorizarReplicas(long agora) {
        try {
            for (String e : replicas.refreshStates(settings, agora)) {
                Instant instante = Instant.now();
                evento(instante, "ESTADO", e);
                if (e.startsWith("ESTADO ") && e.endsWith(" -> MORTA")) {
                    String[] campos = e.split(" ", 3);
                    String replica = campos[1];
                    List<String> chunks = catalogo.all().stream()
                            .filter(chunk -> chunk.replicas().contains(replica))
                            .map(ChunkCatalog.Snapshot::id)
                            .sorted()
                            .toList();
                    evento(instante, "REPLICA_MORTA", replica + ";" + String.join(",", chunks));
                }
            }
        } catch (IOException e) {
            System.err.println("Erro monitorizacao: " + e);
        }
    }

    /** Generates the one-use enrolment token exposed by the Discord admin command. */
    public String gerarTokenReplica() {
        if (emRecuperacao()) throw new IllegalStateException("Registo de novas replicas bloqueado durante RECUPERACAO");
        return replicas.newToken(settings.tokenValidadeMs());
    }

    /** Read-only view used by operational checks and automated integration tests. */
    public List<ChunkCatalog.Snapshot> catalogoAtual() {
        return catalogo.all();
    }

    private void replicar(ChunkCrypto.Sealed s) throws IOException {
        exigirModoNormal();
        if (!chunksEmReplicacao.add(s.id())) return;
        try {
            DadosReparacao dados = new DadosReparacao(s.keyVersion(), s.salt(), s.nonce(), s.ciphertext());
            Set<String> tentadas = new HashSet<>();
            for (int round = 1; round <= settings.maxRounds(); round++) {
                if (encerrando || Thread.currentThread().isInterrupted()) break;
                if (contarCopiasNaoMortas(s.id()) >= fatorReplicacao) break;
                evento("RONDA", s.id() + " " + round);
                boolean tentou = false;
                while (contarCopiasNaoMortas(s.id()) < fatorReplicacao) {
                    if (encerrando || Thread.currentThread().isInterrupted()) break;
                    String destino;
                    long sessao;
                    synchronized (this) {
                        if (contarCopiasNaoMortas(s.id()) >= fatorReplicacao) break;
                        Set<String> excluidas = new HashSet<>(catalogo.get(s.id()).replicas());
                        excluidas.addAll(tentadas);
                        cercasDelete.keySet().stream().filter(k -> k.chunkId().equals(s.id()))
                                .forEach(k -> excluidas.add(k.replica()));
                        Map<String, Long> sessoes = hub.sessoesInventario("tpf-ctl");
                        Optional<String> alvo = replicas.reservarReparacao(s.id(), dados.dados().length,
                                excluidas, sessoes, settings);
                        if (alvo.isEmpty()) break;
                        destino = alvo.get(); sessao = sessoes.get(destino); tentadas.add(destino);
                    }
                    tentou = true;
                    enviarStoreReparacao(s.id(), destino, sessao, dados, true, "selados");
                }
                if (!tentou) break;
            }
            if (contarCopiasNaoMortas(s.id()) < fatorReplicacao)
                evento("SUBREPLICADO", s.id() + " " + contarCopiasNaoMortas(s.id()) + "/" + fatorReplicacao);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        } finally {
            chunksEmReplicacao.remove(s.id());
        }
    }

    // PEDIR INVENTARIOS AS REPLICAS

    synchronized String pedirInventarios() throws IOException {
        if (encerrando) throw new IOException("Lider em encerramento");

        String pedido =
                java.util.UUID.randomUUID().toString();

        String mensagem = Wire.encodeInventarioRequest(
                new Wire.InventarioRequestMessage(pedido));

        String topic = "tpf-ctl";

        Map<String, Long> sessoes =
                hub.sessoesInventario(topic);

        // Registar antes de publicar.
        Map<String, Long> destinos =
                replicas.prepararInventario(
                        pedido,
                        sessoes,
                        System.nanoTime(),
                        TimeUnit.MILLISECONDS.toNanos(
                                Wire.ESPERA_MANIFESTO_MS));

        int falhas = 0;

        for (var destino : destinos.entrySet()) {

            String id = destino.getKey();

            long sessionId = destino.getValue();

            // O pedido e publicado depois de qualquer DELETE anterior na mesma sessao.
            cercasDelete.replaceAll((chave, cerca) ->
                    chave.replica().equals(id) && cerca.sessao() == sessionId
                            ? new CercaDelete(sessionId, cerca.ambigua(), pedido) : cerca);
            boolean enviado;
            try {
                enviado = hub.publicarInventario(topic, mensagem, id, sessionId);
            } catch (RuntimeException error) {
                enviado = false;
            }
            if (!enviado) {
                cercasDelete.replaceAll((chave, cerca) ->
                        chave.replica().equals(id) && cerca.sessao() == sessionId
                                && pedido.equals(cerca.pedidoInventario())
                                ? new CercaDelete(sessionId, cerca.ambigua(), null) : cerca);
            }

            if (!enviado) {

                replicas.cancelarInventario(
                        pedido, id, sessionId);

                falhas++;
            }
        }

        if (falhas > 0) {

            evento("INVENTARIO_ERRO",
                    pedido + ";falhas=" + falhas);
        }

        return pedido;
    }

    private void onInventario(
            String replica,
            long sessionId,
            String pedido,
            List<String> chunkIds) throws IOException {

        if (emRecuperacao()) return;
        // O inventario espontaneo ou anterior ao DELETE nao pode ressuscitar a copia.
        // Um inventario dirigido posterior na mesma ligacao funciona como barreira
        // apenas se a replica processar os comandos sequencialmente.
        synchronized (replicas) {
            if (!replicas.sessaoAtiva(replica, sessionId)) return;
            for (var item : List.copyOf(cercasDelete.entrySet())) {
                ChaveReparacao chave = item.getKey();
                CercaDelete cerca = item.getValue();
                if (!chave.replica().equals(replica) || cerca.sessao() != sessionId
                        || !pedido.equals(cerca.pedidoInventario())) continue;
                if (chunkIds.contains(chave.chunkId())) {
                    if (!catalogo.adicionarReplica(chave.chunkId(), replica)) continue;
                }
                cercasDelete.remove(chave, cerca);
                // Respostas mais antigas ainda pendentes nao podem voltar a introduzir a copia.
                replicas.invalidarInventarios(replica, sessionId);
                replicas.fecharInventarioEspontaneo(replica, sessionId);
            }
        }
        for (String chunkId : chunkIds) {
            if (cercasDelete.containsKey(new ChaveReparacao(chunkId, replica))) continue;
            boolean conhecido;
            synchronized (replicas) {
                if (!replicas.sessaoAtiva(replica, sessionId)) return;
                conhecido = catalogo.adicionarReplica(chunkId, replica);
            }

            if (!conhecido) {

                String mensagem = Wire.encodeDelete(
                        new Wire.DeleteMessage(chunkId));

                boolean enviado = hub.publicarInventario(
                        "tpf-r-" + replica,
                        mensagem,
                        replica,
                        sessionId);

                if (enviado) {
                    evento("DELETE", chunkId + " -> " + replica);
                } else {
                    evento("INVENTARIO_ERRO",
                            replica + ";DELETE;" + chunkId);
                }
            }
        }
    }


    // RECEBER INVENTARIO

    private synchronized void receberInventario(
            String source,
            long sessionId,
            String message) throws IOException {

        Wire.InventarioMessage inventario;

        try {

            inventario = Wire.decodeInventario(message);

        } catch (IllegalArgumentException error) {

            evento("INVENTARIO_REJEITADO",
                    source + ";formato");

            return;
        }

        // Confirmar a identidade autenticada.
        if (!source.equals(inventario.replica())) {

            evento("INVENTARIO_REJEITADO",
                    source + ";identidade");

            return;
        }

        // Validar sessao, pedido e expiracao.
        // Durante a recuperacao apenas inventarios dirigidos desta janela entram no lote.
        PreparacaoRecuperacao preparacao = preparacaoRecuperacao;
        if (emRecuperacao() && preparacao != null
                && preparacao.pedido().equals(inventario.pedido())) {
            boolean aceiteRecuperacao;
            synchronized (replicas) {
                aceiteRecuperacao = !encerrando && replicas.sessaoAtiva(source, sessionId)
                        && preparacao.aceitar(source, sessionId, inventario);
            }
            if (aceiteRecuperacao) {
                evento("INVENTARIO", source + ";" + inventario.pedido() + ";" + inventario.n()
                        + ";" + String.join(",", inventario.chunkIds()));
            } else {
                evento("INVENTARIO_REJEITADO", source + ";" + inventario.pedido());
            }
            return;
        }

        boolean aceite = replicas.aceitarInventario(
                source,
                sessionId,
                inventario.pedido(),
                System.nanoTime());

        if (!aceite) {

            evento("INVENTARIO_REJEITADO",
                    source + ";" + inventario.pedido());

            return;
        }

        evento("INVENTARIO",
                source + ";" + inventario.pedido()
                        + ";" + inventario.n()
                        + ";" + String.join(
                        ",", inventario.chunkIds()));

        if (emRecuperacao()) {
            // Nao tratar o catalogo vazio como autoridade sobre os bytes remotos.
            // A etapa de recolha integrara inventarios no catalogo preparado.
            return;
        }
        onInventario(
                source,
                sessionId,
                inventario.pedido(),
                inventario.chunkIds());

        if (replicas.consumirRegresso(source, sessionId)) {
            evento("REGRESSO", source);
        }
    }

    // ENVIAR DESAFIO DE POSSE

    Optional<String> pedirPosse(String chunkId, String replica) throws IOException {
        return pedirPosse(chunkId, replica, null);
    }

    private Optional<String> pedirPosse(String chunkId, String replica, PosseRonda contexto)
            throws IOException {
        if (emRecuperacao()) return Optional.empty();
        if (encerrando || Thread.currentThread().isInterrupted()) return Optional.empty();

        String topic = "tpf-r-" + replica;

        Long sessionId = hub.sessoesInventario(topic)
                .get(replica);

        if (sessionId == null
                || !replicas.sessaoAtiva(
                replica, sessionId)) {

            return Optional.empty();
        }

        // Verificacao inicial da associacao.

        OptionalLong geracaoInicial =
                catalogo.geracaoReplica(chunkId, replica);

        if (geracaoInicial.isEmpty()) {
            return Optional.empty();
        }

        // Consumir o desafio fora da seccao critica.

        Optional<DesafiosPosse.Desafio> disponivel =
                desafios.consumir(chunkId);

        if (disponivel.isEmpty()) {
            return Optional.empty();
        }

        DesafiosPosse.Desafio desafio =
                disponivel.get();

        String pedido = UUID.randomUUID().toString();

        long prazo = TimeUnit.MILLISECONDS.toNanos(
                settings.ackTimeoutMs());

        String mensagem = Wire.encodePosseRequest(
                new Wire.PosseRequestMessage(
                        pedido,
                        chunkId,
                        desafio.inicio(),
                        desafio.comprimento(),
                        Base64.getDecoder()
                                .decode(desafio.nonce())));

        // Ponto de sincronizacao utilizado pelo teste.
        // Executado fora de qualquer lock.

        antesRegistarPosse();

        ReplicaRegistry.PossePendente pendente;

        boolean enviado;

        synchronized (this) {

            if (encerrando || Thread.currentThread().isInterrupted()) return Optional.empty();
            // Confirmar novamente a sessao.

            Long sessaoAtual =
                    hub.sessoesInventario(topic)
                            .get(replica);

            if (!sessionId.equals(sessaoAtual)
                    || !replicas.sessaoAtiva(
                    replica, sessionId)) {

                return Optional.empty();
            }

            if (contexto != null && replicas.snapshot().stream().noneMatch(r ->
                    r.id.equals(replica) && r.sessionId == sessionId
                            && r.state == ReplicaRegistry.State.VIVA)) return Optional.empty();

            // Revalidar a geracao dentro da seccao critica.
            // Um ACK pode ter alterado G1 para G2.

            OptionalLong geracaoAtual =
                    catalogo.geracaoReplica(
                            chunkId, replica);

            if (geracaoAtual.isEmpty()) {

                return Optional.empty();
            }

            long agora = System.nanoTime();

            boolean registado = replicas.registarPosse(
                    pedido,
                    replica,
                    sessionId,
                    chunkId,
                    desafio.esperado(),
                    agora,
                    prazo,
                    geracaoAtual.getAsLong());

            if (!registado) {

                return Optional.empty();
            }

            pendente = replicas.possePendente(pedido)
                    .orElse(null);

            if (pendente == null) {

                return Optional.empty();
            }

            if (contexto != null) {
                contexto.pedido = pedido;
                contexto.pendente = pendente;
                possesDaRonda.put(pedido, contexto);
            }

            // Publicar antes de libertar o monitor.
            // O ACK nao pode alterar a geracao neste intervalo.

            try {

                enviado = publicarPosse(
                        topic,
                        mensagem,
                        replica,
                        sessionId);

            } catch (IOException | RuntimeException error) {

                enviado = false;
            }
        }

        // A partir daqui ja nao mantemos o monitor.

        if (!enviado) {

            if (replicas.cancelarPosse(pedido, pendente)) {

                evento("POSSE_ERRO",
                        pedido + ";" + replica
                                + ";publicacao");
            }

            return Optional.empty();
        }

        // A ronda aguarda e trata o proprio timeout; nao deixa uma tarefa no temporizador.
        if (contexto != null) return Optional.of(pedido);

        long restante = Math.max(
                0,
                pendente.expiraEm() - System.nanoTime());

        try {

            temporizador.schedule(() -> {

                try {

                    tratarTimeoutPosse(
                            pedido, System.nanoTime());

                } catch (IOException error) {

                    System.err.println(
                            "Erro timeout POSSE: " + error);
                }

            }, restante, TimeUnit.NANOSECONDS);

        } catch (RejectedExecutionException error) {

            if (replicas.cancelarPosse(pedido, pendente)) {

                evento("POSSE_ERRO",
                        pedido + ";" + replica
                                + ";temporizador");
            }

            return Optional.empty();
        }

        return Optional.of(pedido);
    }

    private record AlvoPosse(String chunkId, String replicaId) { }

    void desafiarPosseRonda() throws IOException, InterruptedException {
        if (emRecuperacao()) return;
        List<AlvoPosse> alvos = new java.util.ArrayList<>();
        Set<String> vivas = new HashSet<>();
        for (ReplicaRegistry.Replica r : replicas.snapshot())
            if (r.state == ReplicaRegistry.State.VIVA && r.sessionId > 0) vivas.add(r.id);
        for (ChunkCatalog.Snapshot e : catalogo.all())
            for (String id : e.replicas()) if (vivas.contains(id)) alvos.add(new AlvoPosse(e.id(), id));
        java.util.Collections.shuffle(alvos);
        for (AlvoPosse alvo : alvos) {
            if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            PosseRonda contexto = new PosseRonda();
            try {
                Optional<String> pedido = pedirPosse(alvo.chunkId(), alvo.replicaId(), contexto);
                // Sem desafio disponivel ou sessao perdida antes do registo: tentar outro alvo.
                if (contexto.pedido == null) continue;
                // Mesmo uma publicacao incerta conta como o unico desafio desta ronda.
                if (pedido.isEmpty()) return;
                try {
                    contexto.conclusao.get(Math.max(0, contexto.pendente.expiraEm() - System.nanoTime()),
                            TimeUnit.NANOSECONDS);
                } catch (TimeoutException error) {
                    tratarTimeoutPosse(contexto.pedido, System.nanoTime());
                } catch (ExecutionException error) {
                    throw new IOException("Falha na conclusao POSSE", error.getCause());
                }
                return;
            } finally {
                // O pedido pode ja ter sido concluido por resposta/timeout. Nao tocar nos outros.
                if (contexto.pedido != null) synchronized (this) {
                    replicas.cancelarPosse(contexto.pedido, contexto.pendente);
                    possesDaRonda.remove(contexto.pedido, contexto);
                }
            }
        }
    }

    // Ponto de injecao utilizado nos testes de concorrencia.

    void antesRegistarPosse() throws IOException {
        // Sem comportamento em producao.
    }


// PUBLICACAO ENDERECADA A SESSAO

    boolean publicarPosse(
            String topic,
            String mensagem,
            String replica,
            long sessionId) throws IOException {

        return hub.publicarInventario(
                topic,
                mensagem,
                replica,
                sessionId);
    }


// RECEBER RESPOSTA POSSE

    synchronized void receberPosse(
            String source,
            long sessionId,
            String message) throws IOException {

        Wire.PosseMessage resposta;

        try {

            resposta = Wire.decodePosse(message);

        } catch (IllegalArgumentException error) {

            evento("POSSE_REJEITADO",
                    source + ";formato");

            return;
        }

        if (!source.equals(resposta.replica())) {

            evento("POSSE_REJEITADO",
                    source + ";identidade");

            return;
        }

        var conclusao = replicas.concluirPosse(
                resposta.pedido(),
                source,
                sessionId,
                resposta.hash());

        if (conclusao.isEmpty()) {

            evento("POSSE_REJEITADO",
                    resposta.pedido()
                            + ";" + source
                            + ";contexto");

            return;
        }

        concluirPosseEInformarRonda(conclusao.get());
    }

    private void concluirPosseEInformarRonda(ReplicaRegistry.ConclusaoPosse conclusao)
            throws IOException {
        PosseRonda contexto = possesDaRonda.get(conclusao.pedido());
        try {
            aplicarConclusaoPosse(conclusao);
            if (contexto != null) contexto.conclusao.complete(null);
        } catch (IOException | RuntimeException error) {
            if (contexto != null) contexto.conclusao.completeExceptionally(error);
            throw error;
        }
    }

// TIMEOUT

    synchronized void tratarTimeoutPosse(
            String pedido,
            long agora) throws IOException {

        var conclusao =
                replicas.expirarPosse(pedido, agora);

        if (conclusao.isPresent()) {

            concluirPosseEInformarRonda(conclusao.get());
        }
    }


// APLICAR RESULTADO AO CATALOGO

    private synchronized void aplicarConclusaoPosse(
            ReplicaRegistry.ConclusaoPosse conclusao)
            throws IOException {

        var pendente = conclusao.pendente();

        String detalhe =
                conclusao.pedido()
                        + ";" + pendente.replicaId()
                        + ";" + pendente.chunkId()
                        + ";" + pendente.geracao()
                        + ";" + conclusao.resultado();

        synchronized (replicas) {

            // Confirmar novamente a sessao antes de
            // produzir efeitos no catalogo.

            if (!replicas.sessaoAtiva(
                    pendente.replicaId(),
                    pendente.sessionId())) {

                evento("POSSE_DESATUALIZADA", detalhe);

                return;
            }

            if (conclusao.resultado()
                    == ReplicaRegistry.ResultadoPosse.CORRETA) {

                evento("POSSE_OK", detalhe);

                return;
            }

            boolean removida;

            try {

                removida = catalogo.removerReplicaSeGeracao(
                        pendente.chunkId(),
                        pendente.replicaId(),
                        pendente.geracao());

            } catch (IOException error) {

                evento("POSSE_ERRO",
                        detalhe + ";persistencia");

                throw error;
            }

            if (removida) {

                evento("POSSE_FALHOU", detalhe);

            } else {

                evento("POSSE_DESATUALIZADA", detalhe);
            }
        }
    }

    // REPARACAO ISOLADA: nenhuma espera de rede sob o monitor do lider.
    private boolean dadosValidos(String chunkId, DadosReparacao dados) {
        if (dados == null || dados.versaoChave() != ChunkCrypto.KEY_VERSION
                || dados.salt().length != 32 || dados.nonce().length != 12
                || dados.dados().length < 16) return false;
        try {
            // open valida SHA-256 e autenticidade dos metadados AES-GCM.
            crypto.open(new ChunkCrypto.Sealed(chunkId, dados.versaoChave(),
                    dados.salt(), dados.nonce(), dados.dados()));
            return true;
        } catch (GeneralSecurityException error) {
            return false;
        }
    }

    boolean validarDadosRemotos(
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados) {

        return dadosValidos(
                chunkId,
                new DadosReparacao(versaoChave, salt, nonce, dados));
    }

    private DadosReparacao lerDadosLocais(String chunkId) {
        try {
            if (!chunkId.matches("[a-f0-9]{64}")) return null;
            ChunkCrypto.Sealed s = ChunkCrypto.Sealed.ler(pastaSelados, chunkId);
            DadosReparacao dados = new DadosReparacao(s.keyVersion(), s.salt(),
                    s.nonce(), s.ciphertext());
            return dadosValidos(chunkId, dados) ? dados : null;
        } catch (IOException | RuntimeException error) {
            return null;
        }
    }

    // Recuperacao parcial: fotografia do catalogo, sem ler selados/ ou registos.log.
    public List<Registo> recuperar(long de, long ate) throws IOException, InterruptedException {
        exigirModoNormal();
        return recovery.recuperar(de, ate);
    }

    public Recovery.Resultado recuperarDetalhado(long de, long ate) throws IOException, InterruptedException {
        exigirModoNormal();
        return recovery.recuperarDetalhado(de, ate);
    }

    OptionalLong rttReplica(String id, long sessao) {
        return hub.rttReplica(id, sessao, TimeUnit.MILLISECONDS.toNanos(settings.hbMs()) * 3);
    }

    private record FonteRecuperacao(String id, OptionalLong rtt) { }

    List<String> fontesRecuperacao(ChunkCatalog.Snapshot chunk) {
        List<FonteRecuperacao> fontes = new java.util.ArrayList<>();
        for (var r : replicas.snapshot()) {
            if (r.state != ReplicaRegistry.State.MORTA && chunk.replicas().contains(r.id)
                    && r.sessionId > 0 && Objects.equals(hub.sessoesInventario("tpf-r-" + r.id).get(r.id), r.sessionId))
                fontes.add(new FonteRecuperacao(r.id, rttReplica(r.id, r.sessionId)));
        }
        return fontes.stream().sorted(java.util.Comparator
                .comparing((FonteRecuperacao f) -> f.rtt().isEmpty())
                .thenComparingLong(f -> f.rtt().orElse(Long.MAX_VALUE))
                .thenComparing(FonteRecuperacao::id)).map(FonteRecuperacao::id).toList();
    }

    private DadosReparacao obterDadosRemotos(String chunkId, String origem)
            throws IOException, InterruptedException {
        FetchResultado resultado = obterDadosRemotos(chunkId, origem, false);
        return resultado == null ? null : resultado.dados();
    }

    private FetchResultado obterDadosRemotos(String chunkId, String origem, boolean recuperacao)
            throws IOException, InterruptedException {
        String topic = "tpf-r-" + origem;
        String pedido = UUID.randomUUID().toString();
        FetchPendente pendente;
        synchronized (this) {
            if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            Long sessao = hub.sessoesInventario(topic).get(origem);
            OptionalLong g = catalogo.geracaoReplica(chunkId, origem);
            if (sessao == null || g.isEmpty() || !replicas.sessaoAtiva(origem, sessao)
                    || replicas.snapshot().stream().noneMatch(r -> r.id.equals(origem)
                    && (r.state == ReplicaRegistry.State.VIVA
                    || (recuperacao && r.state == ReplicaRegistry.State.SUSPEITA)))) return null;
            pendente = new FetchPendente(origem, sessao, chunkId, g.getAsLong(),
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.ackTimeoutMs()),
                    recuperacao, new CompletableFuture<>());
            pedidosFetch.put(pedido, pendente);
        }
        try {
            if (recuperacao && encerrando) throw new InterruptedException("Lider em encerramento");
            boolean enviado;
            try {
                enviado = publicarReplica(topic, "FETCH;" + pedido + ";" + chunkId,
                        origem, pendente.sessionId());
            } catch (RuntimeException error) {
                enviado = false;
            }
            if (!enviado) {
                synchronized (this) {
                    if (pedidosFetch.remove(pedido, pendente)) {
                        evento("FETCH_ERRO", pedido + ";" + origem);
                        return null;
                    }
                }
            }
            return pendente.resposta().get(Math.max(0, pendente.expiraEm() - System.nanoTime()),
                    TimeUnit.NANOSECONDS);
        } catch (TimeoutException error) {
            synchronized (this) {
                if (pedidosFetch.remove(pedido, pendente)) {
                    evento("FETCH_TIMEOUT", pedido + ";" + origem);
                    return null;
                }
                try {
                    return pendente.resposta().getNow(null);
                } catch (java.util.concurrent.CompletionException concluido) {
                    if (concluido.getCause() instanceof InterruptedException e) throw e;
                    throw new IOException(concluido.getCause());
                }
            }
        } catch (ExecutionException error) {
            if (error.getCause() instanceof InterruptedException e) throw e;
            throw new IOException(error.getCause());
        } finally {
            synchronized (this) { pedidosFetch.remove(pedido, pendente); }
        }
    }

    void receberData(String source, long sessionId, String mensagem)
            throws IOException {
        Wire.DataMessage resposta;
        try {
            resposta = Wire.decodeData(mensagem);
        } catch (IllegalArgumentException error) {
            evento("DATA_REJEITADO", source + ";formato");
            return;
        }
        if (!source.equals(resposta.replica())) {
            evento("DATA_REJEITADO", source + ";formato/identidade");
            return;
        }
        String pedido = resposta.pedido();
        FetchPendente pendente;
        synchronized (this) {
            pendente = pedidosFetch.get(pedido);
            if (pendente == null || !source.equals(pendente.replica())
                    || sessionId != pendente.sessionId()
                    || !resposta.chunkId().equals(pendente.chunkId())
                    || System.nanoTime() - pendente.expiraEm() >= 0) {
                evento("DATA_REJEITADO", source + ";" + pedido);
                return;
            }
        }
        DadosReparacao dados = new DadosReparacao(
                resposta.versaoChave(), resposta.salt(),
                resposta.nonce(), resposta.dados());
        byte[] claro = null;
        boolean validos;
        if (pendente.recuperacao()) {
            try {
                // open verifica SHA-256 antes de AES-GCM e valida versao/AAD/tag.
                claro = crypto.open(new ChunkCrypto.Sealed(pendente.chunkId(), dados.versaoChave(),
                        dados.salt(), dados.nonce(), dados.dados()));
                validos = true;
            } catch (GeneralSecurityException | RuntimeException erro) {
                validos = false;
            }
        } else {
            validos = validarDadosRemotos(pendente.chunkId(), resposta.versaoChave(),
                    resposta.salt(), resposta.nonce(), resposta.dados());
        }
        synchronized (this) {
            if (pedidosFetch.get(pedido) != pendente) return;
            synchronized (replicas) {
                if (!replicas.sessaoAtiva(source, sessionId)
                        || System.nanoTime() - pendente.expiraEm() >= 0) {
                    evento("DATA_REJEITADO", source + ";sessao/prazo");
                    return;
                }
                OptionalLong geracaoAtual =
                        catalogo.geracaoReplica(pendente.chunkId(), source);
                if (geracaoAtual.isEmpty()
                        || geracaoAtual.getAsLong() != pendente.geracao()) {
                    if (pedidosFetch.remove(pedido, pendente)) {
                        evento("DATA_DESATUALIZADO", pendente.chunkId() + ";" + source);
                        pendente.resposta().complete(null);
                    }
                    return;
                }
                if (!pedidosFetch.remove(pedido, pendente)) return;
                try {
                    if (!validos) {
                        if (pendente.recuperacao()) {
                            evento("INTEGRIDADE", pendente.chunkId() + ";" + source);
                            pendente.resposta().complete(new FetchResultado(null, null, true));
                        } else {
                            catalogo.removerReplicaSeGeracao(
                                    pendente.chunkId(), source, pendente.geracao());
                            evento("DATA_CORROMPIDO", pendente.chunkId() + ";" + source);
                            pendente.resposta().complete(null);
                        }
                    } else {
                        evento("DATA_OK", pendente.chunkId() + ";" + source);
                        pendente.resposta().complete(new FetchResultado(dados, claro, false));
                    }
                } catch (IOException | RuntimeException error) {
                    pendente.resposta().completeExceptionally(error);
                    throw error;
                }
            }
        }
    }

    private boolean enviarStoreReparacao(String chunkId, String destino, long sessionId,
                                         DadosReparacao dados) throws IOException, InterruptedException {
        return enviarStoreReparacao(chunkId, destino, sessionId, dados, false, "");
    }

    private boolean enviarStoreReparacao(String chunkId, String destino, long sessionId,
                                         DadosReparacao dados, boolean inicial,
                                         String origem) throws IOException, InterruptedException {
        return enviarStoreReparacao(chunkId, destino, sessionId, dados, inicial, origem, null);
    }

    private boolean enviarStoreReparacao(String chunkId, String destino, long sessionId,
                                         DadosReparacao dados, boolean inicial,
                                         String origem, String pedidoReparacao)
            throws IOException, InterruptedException {
        ChaveReparacao chave = new ChaveReparacao(chunkId, destino);
        StoreReparacao pendente = new StoreReparacao(sessionId, dados.dados().length,
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.ackTimeoutMs()),
                new CompletableFuture<>(), inicial, origem, pedidoReparacao);
        boolean registado = false;
        try {
            String header = dados.versaoChave() + ";" + Base64.getEncoder().encodeToString(dados.salt())
                    + ";" + Base64.getEncoder().encodeToString(dados.nonce());
            String mensagem = "STORE;" + chunkId + ";"
                    + Base64.getEncoder().encodeToString(header.getBytes(StandardCharsets.UTF_8))
                    + ";" + Base64.getEncoder().encodeToString(dados.dados());
            boolean enviado;
            synchronized (this) {
                if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
                if (contarCopiasNaoMortas(chunkId) >= fatorReplicacao
                        || !replicas.sessaoAtiva(destino, sessionId)
                        || cercasDelete.containsKey(chave)
                        || catalogo.geracaoReplica(chunkId, destino).isPresent()) return false;
                // ACK nao tem pedido: nunca reenviar ao mesmo par na mesma sessao
                // depois de uma tentativa (inclusive timeout ou falha ambigua).
                if (Objects.equals(sessoesStoreTentadas.get(chave), sessionId)) return false;
                registado = storesReparacao.putIfAbsent(chave, pendente) == null;
                if (!registado) return false;
                sessoesStoreTentadas.put(chave, sessionId);
                if (inicial) evento("STORE", chunkId + " -> " + destino);
                if (pedidoReparacao != null) {
                    evento("REPARACAO_STORE",
                            pedidoReparacao + ";" + chunkId + ";" + origem + ";" + destino);
                }
                try {
                    enviado = publicarReplica("tpf-r-" + destino, mensagem, destino, sessionId);
                } catch (RuntimeException error) {
                    enviado = false;
                }
            }
            // A espera por ACK ocorre fora do monitor.
            if (!enviado) {
                synchronized (this) {
                    if (storesReparacao.remove(chave, pendente)) {
                        replicas.release(destino, pendente.tamanho());
                        evento("REPARACAO_ERRO", chunkId + ";" + destino);
                        return false;
                    }
                }
            }
            return pendente.resposta().get(Math.max(0, pendente.expiraEm() - System.nanoTime()),
                    TimeUnit.NANOSECONDS);
        } catch (TimeoutException error) {
            synchronized (this) {
                if (storesReparacao.remove(chave, pendente)) {
                    replicas.release(destino, pendente.tamanho());
                    evento("REPARACAO_TIMEOUT", chunkId + ";" + destino);
                    return false;
                }
                return pendente.resposta().getNow(false);
            }
        } catch (ExecutionException error) {
            throw new IOException(error.getCause());
        } finally {
            synchronized (this) {
                if (!registado || storesReparacao.remove(chave, pendente))
                    replicas.release(destino, pendente.tamanho());
            }
        }
    }

    boolean publicarReplica(
            String topic,
            String payload,
            String replicaId,
            long sessionId) {

        if (emRecuperacao() && !(payload.startsWith("FETCH;")
                || payload.startsWith("MANIFESTO?;") || payload.startsWith("INVENTARIO?;"))) return false;
        return hub.publicarInventario(
                topic, payload, replicaId, sessionId);
    }

    private synchronized boolean receberAckReparacao(String source, long sessionId,
                                                     String chunkId, String hash) throws IOException {
        ChaveReparacao chave = new ChaveReparacao(chunkId, source);
        StoreReparacao pendente = storesReparacao.get(chave);
        if (pendente == null) return false;
        synchronized (replicas) {
            if (!chunkId.equals(hash) || sessionId != pendente.sessionId()
                    || !replicas.sessaoAtiva(source, sessionId)
                    || System.nanoTime() - pendente.expiraEm() >= 0) {
                evento("ACK-REJEITADO", chunkId + ";" + source);
                return true;
            }
            try {
                boolean durable = catalogo.ack(chunkId, source, quorumAtual());
                replicas.confirmed(source, pendente.tamanho());
                storesReparacao.remove(chave, pendente);
                pendente.resposta().complete(true);
                evento(pendente.inicial() ? "ACK" : "REPARACAO",
                        pendente.inicial()
                                ? chunkId + " " + source
                                : chunkId + ";" + pendente.origem() + ";" + source);
                if (pendente.pedidoReparacao() != null) {
                    evento("REPARACAO_ACK",
                            pendente.pedidoReparacao() + ";" + chunkId + ";" + source);
                }
                if (durable) evento("DURAVEL", chunkId);
            } catch (IOException error) {
                pendente.resposta().completeExceptionally(error);
                throw error;
            }
            return true;
        }
    }

    private long contarCopiasNaoMortas(String chunkId) {
        ChunkCatalog.Snapshot entrada = catalogo.get(chunkId);
        if (entrada == null) return 0;
        return replicas.snapshot().stream().filter(r -> r.state != ReplicaRegistry.State.MORTA
                && entrada.replicas().contains(r.id)).count();
    }

    private long contarCopiasParaReparacao(String chunkId) {
        if (!FalhasDeliberadas.ativa(4)) return contarCopiasNaoMortas(chunkId);
        ChunkCatalog.Snapshot entrada = catalogo.get(chunkId);
        if (entrada == null) return 0;
        return replicas.snapshot().stream().filter(r -> r.state == ReplicaRegistry.State.VIVA
                && entrada.replicas().contains(r.id)).count();
    }

    // Visao para testes de libertacao das reservas, sem expor o estado mutavel.
    long reservaAtual(String replica) {
        return replicas.snapshot().stream().filter(r -> r.id.equals(replica))
                .mapToLong(r -> r.reserved).sum();
    }

    int pedidosFetchPendentes() {
        return pedidosFetch.size();
    }

    long sessaoReplicaParaTeste(String replicaId) {
        return hub.sessoesInventario("tpf-r-" + replicaId)
                .getOrDefault(replicaId, -1L);
    }

    // A prioridade e uma fotografia; a elegibilidade e confirmada ao reclamar o chunk.
    private record CandidatoReparacao(String chunkId, long copias, int alvoR) { }

    private List<CandidatoReparacao> candidatosReparacao() {
        List<CandidatoReparacao> fotografia;
        synchronized (this) {
            synchronized (replicas) {
                synchronized (catalogo) {
                    Set<String> naoMortas = new HashSet<>();
                    for (ReplicaRegistry.Replica r : replicas.snapshot()) {
                        if (r.state != ReplicaRegistry.State.MORTA
                                && (!FalhasDeliberadas.ativa(4) || r.state == ReplicaRegistry.State.VIVA))
                            naoMortas.add(r.id);
                    }
                    fotografia = catalogo.all().stream()
                            .map(e -> new CandidatoReparacao(e.id(), e.replicas().stream()
                                    .filter(naoMortas::contains).count(), fatorReplicacao))
                            .filter(c -> c.copias() < c.alvoR())
                            .toList();
                }
            }
        }
        return fotografia.stream()
                .sorted(java.util.Comparator.comparingLong(CandidatoReparacao::copias)
                        .thenComparing(CandidatoReparacao::chunkId))
                .toList();
    }

    // Ponto de teste: fora dos monitores, depois da fotografia e antes da reclamacao.
    void antesTentarReparacao(String chunkId) throws InterruptedException { }

    // Compatibilidade: a ronda isolada anterior nao impunha limite.
    int repararRonda() throws IOException, InterruptedException {
        return repararRonda(Integer.MAX_VALUE);
    }

    // O retorno continua a contar STORE confirmados; o orcamento conta chunks iniciados.
    int repararRonda(int limiteChunks) throws IOException, InterruptedException {
        if (limiteChunks < 0) throw new IllegalArgumentException("Limite de reparacoes negativo");
        if (emRecuperacao()) return 0;
        if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
        int reparadas = 0;
        int iniciadas = 0;
        List<CandidatoReparacao> candidatos = candidatosReparacao();
        // SUBREPLICADO documenta a fotografia inicial, uma vez por candidato.
        // O resultado da tentativa e registado separadamente em REPARACAO.
        for (CandidatoReparacao candidato : candidatos) {
            if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            evento("SUBREPLICADO", candidato.chunkId() + " " + candidato.copias()
                    + "/" + candidato.alvoR());
        }
        for (CandidatoReparacao candidato : candidatos) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            if (iniciadas >= limiteChunks) break;
            String chunkId = candidato.chunkId();
            antesTentarReparacao(chunkId);
            ChunkCatalog.Snapshot entrada;
            synchronized (this) {
                synchronized (replicas) {
                    synchronized (catalogo) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                        entrada = catalogo.get(chunkId);
                        if (entrada == null || contarCopiasParaReparacao(chunkId) >= fatorReplicacao
                                || !chunksEmReplicacao.add(chunkId)) continue;
                        // So uma tentativa que adquiriu a exclusividade gasta orcamento.
                        iniciadas++;
                        reparacoesEmCurso.add(chunkId);
                    }
                }
            }
            String pedidoReparacao = UUID.randomUUID().toString();
            int ackCiclo = 0;
            boolean inicioRegistado = false;
            String resultadoCiclo = "FALHADA";
            try {
                evento("REPARACAO_INICIO", pedidoReparacao + ";" + chunkId);
                inicioRegistado = true;
                DadosReparacao dados = lerDadosLocais(chunkId);
                String origemDados = dados == null ? null : "selados";
                if (dados == null) {
                    for (String origem : entrada.replicas()) {
                        dados = obterDadosRemotos(chunkId, origem);
                        if (dados != null) {
                            origemDados = origem;
                            break;
                        }
                    }
                }
                if (dados == null) {
                    evento("REPARACAO_SEM_FONTE", chunkId);
                } else {
                    Set<String> tentadas = new HashSet<>();
                    while (contarCopiasParaReparacao(chunkId) < fatorReplicacao) {
                        if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
                        String destino;
                        long sessionId;
                        synchronized (this) {
                            if (contarCopiasParaReparacao(chunkId) >= fatorReplicacao) break;
                            Set<String> excluidas = new HashSet<>(catalogo.get(chunkId).replicas());
                            excluidas.addAll(tentadas);
                            cercasDelete.keySet().stream().filter(k -> k.chunkId().equals(chunkId))
                                    .forEach(k -> excluidas.add(k.replica()));
                            Map<String, Long> sessoes = hub.sessoesInventario("tpf-ctl");
                            sessoes.forEach((id, sessao) -> {
                                if (Objects.equals(sessoesStoreTentadas.get(new ChaveReparacao(chunkId, id)), sessao)
                                        || !sessao.equals(hub.sessoesInventario("tpf-r-" + id).get(id)))
                                    excluidas.add(id);
                            });
                            Optional<String> escolhido = replicas.reservarReparacao(chunkId,
                                    dados.dados().length, excluidas, sessoes, settings);
                            if (escolhido.isEmpty()) {
                                evento("REPARACAO_SEM_DESTINO", chunkId);
                                break;
                            }
                            destino = escolhido.get();
                            sessionId = sessoes.get(destino);
                            tentadas.add(destino);
                        }
                        if (enviarStoreReparacao(
                                chunkId, destino, sessionId, dados, false, origemDados,
                                pedidoReparacao)) {
                            reparadas++;
                            ackCiclo++;
                        }
                    }
                }
                if (contarCopiasParaReparacao(chunkId) >= fatorReplicacao) {
                    resultadoCiclo = "COMPLETA";
                } else if (ackCiclo > 0) {
                    resultadoCiclo = "PARCIAL";
                }
            } catch (InterruptedException error) {
                resultadoCiclo = "INTERROMPIDA";
                Thread.currentThread().interrupt();
                throw error;
            } finally {
                try {
                    if (inicioRegistado) {
                        if (!resultadoCiclo.equals("INTERROMPIDA")) {
                            if (contarCopiasParaReparacao(chunkId) >= fatorReplicacao) {
                                resultadoCiclo = "COMPLETA";
                            } else if (ackCiclo > 0) {
                                resultadoCiclo = "PARCIAL";
                            }
                        }
                        evento("REPARACAO_FIM",
                                pedidoReparacao + ";" + chunkId + ";" + resultadoCiclo);
                    }
                } finally {
                    synchronized (this) {
                        reparacoesEmCurso.remove(chunkId);
                        chunksEmReplicacao.remove(chunkId);
                    }
                }
            }
        }
        return reparadas;
    }

    // Ronda isolada de excesso. Nao aguarda mensagens da replica.
    // Publicacao isolada; o scheduler sera acrescentado noutra etapa.
    // Devolve a versao atribuida ou vazio se nao houver publicacao.
    OptionalLong publicarManifesto() throws IOException, GeneralSecurityException {
        if (emRecuperacao()) return OptionalLong.empty();
        synchronized (lockManifestos) {
            if (encerrando || Thread.currentThread().isInterrupted()) return OptionalLong.empty();
            ChunkCatalog.CapturaManifesto captura = catalogo.capturarManifesto();
            Map<String, Long> destinos = destinosManifesto();
            if (destinos.isEmpty()) return OptionalLong.empty();
            long agora = System.nanoTime();
            if (!distribuicaoIncompleta && captura.revisao() == revisaoDistribuida && destinos.equals(destinosDistribuidos)
                    && agora - ultimaDistribuicaoNanos < TimeUnit.MILLISECONDS.toNanos(Wire.MANIFESTO_MS))
                return OptionalLong.empty();

            distribuicaoIncompleta = true;
            long versao = manifestos.proximaVersao();
            String mensagem = Wire.encodeManifesto(manifestos.cifrar(versao, captura.serializar()));
            boolean completa = true;
            for (var destino : new java.util.TreeMap<>(destinos).entrySet()) {
                if (encerrando || Thread.currentThread().isInterrupted()) {
                    completa = false;
                    break;
                }
                String id = destino.getKey();
                long sessao = destino.getValue();
                boolean enviado = false;
                try {
                    if (replicas.snapshot().stream().anyMatch(r -> r.id.equals(id)
                            && r.state == ReplicaRegistry.State.VIVA && r.sessionId == sessao)) {
                        enviado = publicarReplica("tpf-r-" + id, mensagem, id, sessao);
                    }
                } catch (RuntimeException erro) {
                    // Encaminhamento incerto: nao reutilizar a versao.
                }
                if (!enviado) {
                    completa = false;
                    evento("MANIFESTO_ERRO", versao + ";" + id);
                }
            }
            evento("MANIFESTO", Long.toString(versao));
            if (completa) {
                distribuicaoIncompleta = false;
                revisaoDistribuida = captura.revisao();
                destinosDistribuidos = Map.copyOf(destinos);
                ultimaDistribuicaoNanos = System.nanoTime();
            }
            return OptionalLong.of(versao);
        }
    }

    private Map<String, Long> destinosManifesto() {
        Map<String, Long> destinos = new java.util.HashMap<>();
        for (ReplicaRegistry.Replica r : replicas.snapshot()) {
            if (r.state != ReplicaRegistry.State.VIVA || r.sessionId <= 0) continue;
            Long sessao = hub.sessoesInventario("tpf-r-" + r.id).get(r.id);
            if (sessao != null && sessao == r.sessionId) destinos.put(r.id, sessao);
        }
        return destinos;
    }

    long versaoManifestoAtual() { return manifestos.versaoAtual(); }

    byte[] abrirManifesto(Wire.ManifestoMessage mensagem) throws IOException, GeneralSecurityException {
        return manifestos.abrir(mensagem);
    }

    // Uma unica janela por arranque: a resposta MANIFESTO nao transporta o pedido.
    synchronized void iniciarRecolhaManifestos(long prazoNanos, java.util.function.LongSupplier relogio) {
        if (!emRecuperacao() || encerrando || recolhaManifestos != null)
            throw new IllegalStateException("Recolha indisponivel ou ja iniciada");
        recolhaManifestos = new RecolhaManifestos(prazoNanos, relogio);
    }

    private void continuarRecolhaManifestos() {
        if (encerrando) return;
        try {
            passoRecolhaManifestos();
        } catch (IOException | RuntimeException erro) {
            System.err.println("Erro recolha MANIFESTO: " + erro);
        }
        RecolhaManifestos recolha = recolhaManifestos;
        if (!encerrando && recolha != null && !recolha.fechada()) {
            try {
                temporizador.schedule(this::continuarRecolhaManifestos, 50, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException ignorado) { /* encerramento */ }
        } else if (!encerrando && recolha != null && recolha.selecionado().isPresent()) {
            try {
                iniciarPreparacaoRecuperacao(TimeUnit.MILLISECONDS.toNanos(Wire.ESPERA_MANIFESTO_MS), System::nanoTime);
                temporizador.schedule(this::continuarPreparacaoRecuperacao, 0, TimeUnit.MILLISECONDS);
            } catch (IOException | RuntimeException erro) {
                try { evento("RECUPERACAO_PENDENTE", "preparacao_falhou;" + erro); }
                catch (IOException ignorado) { System.err.println(erro); }
            }
        }
    }

    // Nao esperar pela rede. As sessoes que subscrevem durante a janela tambem recebem o pedido.
    void passoRecolhaManifestos() throws IOException {
        RecolhaManifestos recolha = recolhaManifestos;
        if (encerrando || recolha == null || recolha.fechada()) return;
        if (!recolha.aberta()) {
            boolean terminou;
            synchronized (replicas) {
                Map<String, Long> ativas = new java.util.HashMap<>();
                for (ReplicaRegistry.Replica r : replicas.snapshot()) {
                    if (r.sessionId > 0) ativas.put(r.id, r.sessionId);
                }
                terminou = recolha.terminar(ativas);
            }
            if (terminou) {
                Optional<RecolhaManifestos.Candidato> escolhido = recolha.selecionado();
                if (escolhido.isPresent()) {
                    var c = escolhido.get();
                    evento("MANIFESTO_SELECIONADO", c.versao() + ";" + c.replica());
                } else {
                    evento("RECUPERACAO_PENDENTE", "sem_manifesto_valido");
                }
            }
            return;
        }
        String mensagem = Wire.encodeManifestoRequest(new Wire.ManifestoRequestMessage(recolha.pedido()));
        for (var entrada : hub.sessoesInventario("tpf-ctl").entrySet()) {
            String id = entrada.getKey();
            long sessao = entrada.getValue();
            synchronized (replicas) {
                if (encerrando || !replicas.sessaoAtiva(id, sessao)
                        || !recolha.solicitar(id, sessao)) continue;
            }
            // O pedido esta registado antes do encaminhamento. Nao adquirir o lock do hub sob o registry.
            if (encerrando || !recolha.aberta()
                    || !publicarReplica("tpf-ctl", mensagem, id, sessao)) {
                recolha.falhaEnvio(id, sessao);
                evento("MANIFESTO_ERRO", id + ";publicacao");
            }
        }
    }

    // A preparacao nunca usa a pasta definitiva. Em testes isolados o inicio e explicito.
    void iniciarPreparacaoRecuperacao(long prazoNanos, java.util.function.LongSupplier relogio) throws IOException {
        synchronized (lockPreparacaoRecuperacao) {
            if (!emRecuperacao() || encerrando || preparacaoRecuperacao != null)
                throw new IllegalStateException("Preparacao indisponivel ou ja iniciada");
            var candidato = manifestoSelecionado().orElseThrow(() -> new IOException("Sem manifesto validado"));
            preparacaoRecuperacao = new PreparacaoRecuperacao(pastaPreparacao, catalogo,
                    candidato.catalogo(), prazoNanos, relogio);
        }
    }

    private void continuarPreparacaoRecuperacao() {
        if (encerrando) return;
        try {
            passoPreparacaoRecuperacao();
        } catch (IOException | RuntimeException erro) {
            try { evento("RECUPERACAO_PENDENTE", "inventarios_falharam;" + erro); }
            catch (IOException ignorado) { System.err.println(erro); }
            return;
        }
        if (!encerrando && estadoPreparacaoRecuperacao() == PreparacaoRecuperacao.Estado.ABERTA) {
            try { temporizador.schedule(this::continuarPreparacaoRecuperacao, 50, TimeUnit.MILLISECONDS); }
            catch (RejectedExecutionException ignorado) { /* encerramento */ }
        } else if (!encerrando && estadoPreparacaoRecuperacao() == PreparacaoRecuperacao.Estado.CONCLUIDA) {
            // FETCH espera por DATA; nunca bloquear o temporizador de heartbeats.
            try { executorRecuperacao.submit(this::continuarRecuperacaoTotal); }
            catch (RejectedExecutionException ignorado) { /* encerramento */ }
        }
    }

    void passoPreparacaoRecuperacao() throws IOException {
        synchronized (lockPreparacaoRecuperacao) {
            var prep = preparacaoRecuperacao;
            if (encerrando || prep == null || prep.estado() != PreparacaoRecuperacao.Estado.ABERTA) return;
            if (!prep.aberta()) {
                Optional<List<PreparacaoRecuperacao.Inventario>> lote;
                synchronized (replicas) {
                    Map<String, Long> ativas = new java.util.HashMap<>();
                    for (var r : replicas.snapshot()) if (r.sessionId > 0) ativas.put(r.id, r.sessionId);
                    lote = prep.fechar(ativas);
                }
                if (lote.isPresent()) {
                    prep.aplicar(lote.get());
                    evento("INVENTARIOS_RECUPERACAO_CONCLUIDOS", prep.pedido());
                }
                return;
            }
            String mensagem = Wire.encodeInventarioRequest(new Wire.InventarioRequestMessage(prep.pedido()));
            for (var e : hub.sessoesInventario("tpf-ctl").entrySet()) {
                String id = e.getKey(); long sessao = e.getValue();
                synchronized (replicas) {
                    if (encerrando || !replicas.sessaoAtiva(id, sessao) || !prep.solicitar(id, sessao)) continue;
                }
                boolean enviado;
                try { enviado = !encerrando && prep.aberta() && publicarReplica("tpf-ctl", mensagem, id, sessao); }
                catch (RuntimeException erro) { enviado = false; }
                if (!enviado) {
                    prep.falhaEnvio(id, sessao);
                    evento("INVENTARIO_ERRO", id + ";recuperacao;publicacao");
                }
            }
        }
    }

    private void continuarRecuperacaoTotal() {
        try { recuperarTudo(); }
        catch (InterruptedException erro) { Thread.currentThread().interrupt(); }
        catch (IOException | RuntimeException erro) {
            try { evento("RECUPERACAO_PENDENTE", "finalizacao_falhou;" + erro); }
            catch (IOException ignorado) { System.err.println(erro); }
        }
    }

    // Exclusividade da finalizacao, sem manter o monitor do lider durante FETCH.
    void recuperarTudo() throws IOException, InterruptedException {
        recuperarTudo(null);
    }

    // Ponto de injecao de falha entre movimentos atomicos (testes).
    void recuperarTudo(CommitRecuperacao.Mover mover) throws IOException, InterruptedException {
        synchronized (lockFinalizacaoRecuperacao) {
            if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            if (!emRecuperacao() || estadoPreparacaoRecuperacao() != PreparacaoRecuperacao.Estado.CONCLUIDA
                    || Files.exists(pastaBase.resolve(MARCADOR_RECUPERACAO)))
                throw new IOException("Recuperacao total indisponivel; commit pendente exige reinicio");
            long versao = manifestoSelecionado().orElseThrow(() -> new IOException("Sem manifesto validado")).versao();
            Path novos = Files.createTempDirectory(pastaPreparacao, "desafios-recuperados-");
            DesafiosPosse novosDesafios = new DesafiosPosse(novos);
            List<Registo> registos = criarRecovery(catalogo, novosDesafios).recuperarTudo();
            novosDesafios.validarEstado();
            if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
            // Se a perda foi parcial, nao fazer regredir uma versao local ainda valida.
            versao = Math.max(versao, new Manifestos(pastaBase, crypto).versaoAtual());
            var commit = CommitRecuperacao.preparar(pastaBase, catalogo.paraManifesto(), registos, versao, novos);
            if (mover == null) CommitRecuperacao.instalar(pastaBase, commit);
            else CommitRecuperacao.instalar(pastaBase, commit, mover);
            // Reabrir TODAS as dependencias na pasta definitiva, nunca continuar a escrever na temporaria.
            ChunkCatalog definitivo = new ChunkCatalog(pastaBase);
            DesafiosPosse desafiosDefinitivos = new DesafiosPosse(pastaBase);
            desafiosDefinitivos.validarEstado();
            Manifestos manifestosDefinitivos = new Manifestos(pastaBase, crypto);
            Files.createDirectories(pastaSelados);
            synchronized (this) {
                if (encerrando || Thread.currentThread().isInterrupted()) throw new InterruptedException();
                FileChannel novoLog = FileChannel.open(pastaBase.resolve("registos.log"),
                        StandardOpenOption.WRITE, StandardOpenOption.APPEND);
                try {
                    evento("RECUPERADO", commit.evento());
                    CommitRecuperacao.concluir(pastaBase);
                } catch (IOException | RuntimeException erro) {
                    novoLog.close();
                    throw erro;
                }
                log = novoLog;
                catalogo = definitivo;
                desafios = desafiosDefinitivos;
                manifestos = manifestosDefinitivos;
                recovery = criarRecovery(definitivo, null);
                ultimoLsn = commit.ultimo();
                estadoArranque = EstadoArranque.NORMAL; // publicar estado apenas depois de instalar dependencias
                if (iniciarAutomaticamente) iniciarReconciliador();
            }
            // Apenas inventarios NOVOS podem causar DELETE; nao reutilizar o lote antigo.
            if (!encerrando) {
                try { pedirInventarios(); }
                catch (IOException | RuntimeException erro) {
                    try { evento("INVENTARIO_ERRO", "pos_recuperacao;" + erro); }
                    catch (IOException ignorado) { System.err.println(erro); }
                }
            }
        }
    }

    PreparacaoRecuperacao.Estado estadoPreparacaoRecuperacao() {
        var prep = preparacaoRecuperacao;
        return prep == null ? null : prep.estado();
    }

    List<PreparacaoRecuperacao.Desconhecido> desconhecidosRecuperacao() {
        var prep = preparacaoRecuperacao;
        return prep == null ? List.of() : prep.desconhecidos();
    }

    Optional<RecolhaManifestos.Candidato> manifestoSelecionado() {
        RecolhaManifestos recolha = recolhaManifestos;
        return recolha == null ? Optional.empty() : recolha.selecionado();
    }

    boolean recolhaManifestosTerminada() {
        RecolhaManifestos recolha = recolhaManifestos;
        return recolha != null && recolha.fechada();
    }

    // Mesmo caminho chamado pelo hub: validar antes e depois da criptografia fora dos locks.
    void receberManifestoRecuperacao(String source, long sessionId, String mensagem) throws IOException {
        RecolhaManifestos recolha = recolhaManifestos;
        if (encerrando || recolha == null || !replicas.sessaoAtiva(source, sessionId)
                || !recolha.elegivel(source, sessionId)) {
            evento("MANIFESTO_REJEITADO", source + ";sessao_ou_janela");
            return;
        }
        Wire.ManifestoMessage m;
        byte[] conteudo;
        try {
            m = Wire.decodeManifesto(mensagem);
            conteudo = manifestos.abrir(m); // SHA-256 -> GCM -> versao autenticada -> catalogo
        } catch (IOException | GeneralSecurityException | IllegalArgumentException erro) {
            evento("MANIFESTO_REJEITADO", source + ";integridade_ou_formato");
            return;
        }
        boolean aceite;
        synchronized (replicas) {
            aceite = !encerrando && replicas.sessaoAtiva(source, sessionId)
                    && recolha.aceitar(source, sessionId, m.versao(), conteudo);
        }
        evento(aceite ? "MANIFESTO_CANDIDATO" : "MANIFESTO_REJEITADO", source + ";" + m.versao());
    }

    // Para a futura recuperacao total: so avanca a versao apos autenticacao e validacao.
    void registarVersaoManifestoRecuperada(Wire.ManifestoMessage mensagem)
            throws IOException, GeneralSecurityException {
        synchronized (lockManifestos) {
            manifestos.abrir(mensagem);
            manifestos.avancarAte(mensagem.versao());
            revisaoDistribuida = -1;
            distribuicaoIncompleta = true;
        }
    }

    int removerExcedentesRonda() throws IOException {
        if (emRecuperacao()) return 0;
        int removidas = 0;
        for (ChunkCatalog.Snapshot entrada : catalogo.all()) {
            if (encerrando || Thread.currentThread().isInterrupted()) break;
            String chunkId = entrada.id();
            // Exclusao mutua com as rondas de STORE inicial e reparacao.
            if (!chunksEmReplicacao.add(chunkId)) continue;
            try {
                synchronized (this) {
                    while (true) {
                        if (encerrando || Thread.currentThread().isInterrupted()) break;
                        if (cercasDelete.entrySet().stream().anyMatch(e ->
                                e.getKey().chunkId().equals(chunkId) && e.getValue().ambigua())) break;
                        ChunkCatalog.Snapshot atual = catalogo.get(chunkId);
                        if (atual == null) break;
                        List<ReplicaRegistry.Replica> copias = copiasNaoMortas(atual);
                        if (copias.size() <= fatorReplicacao) break;
                        ReplicaRegistry.Replica alvo = copias.get(0);
                        ChaveReparacao chave = new ChaveReparacao(chunkId, alvo.id);
                        if (storesReparacao.containsKey(chave) || cercasDelete.containsKey(chave)) break;
                        Long sessao = hub.sessoesInventario("tpf-r-" + alvo.id).get(alvo.id);
                        if (sessao == null || sessao != alvo.sessionId) {
                            evento("EXCESSO_ERRO", chunkId + ";" + alvo.id + ";sem-sessao");
                            break;
                        }
                        OptionalLong g = catalogo.geracaoReplica(chunkId, alvo.id);
                        if (g.isEmpty()) break;
                        String mensagem = Wire.encodeDelete(new Wire.DeleteMessage(chunkId));
                        // Revalidar estados, capacidade, sessao e geracao no ponto de remocao.
                        // Ordem: LeaderBot -> ReplicaRegistry -> ChunkCatalog.
                        // Nunca chamar o hub enquanto mantemos o lock do registry.
                        synchronized (replicas) {
                            List<ReplicaRegistry.Replica> recentes = copiasNaoMortas(catalogo.get(chunkId));
                            if (recentes.size() <= fatorReplicacao
                                    || !recentes.get(0).id.equals(alvo.id)
                                    || !replicas.sessaoAtiva(alvo.id, sessao)
                                    || storesReparacao.containsKey(chave)) break;
                            evento("EXCESSO", chunkId + ";" + recentes.size() + ";" + fatorReplicacao);
                            if (!catalogo.removerReplicaSeGeracao(chunkId, alvo.id, g.getAsLong())) break;
                            // Por defeito tratar como ambigua ate o encaminhamento terminar.
                            replicas.invalidarInventarios(alvo.id, sessao);
                            cercasDelete.put(chave, new CercaDelete(sessao, true, null));
                        }
                        boolean enviado;
                        try {
                            enviado = publicarReplica("tpf-r-" + alvo.id, mensagem, alvo.id, sessao);
                        } catch (RuntimeException error) {
                            enviado = false;
                        }
                        removidas++; // remocao logica persistida, nao confirmacao fisica
                        if (!enviado) {
                            evento("EXCESSO_ERRO", chunkId + ";" + alvo.id + ";publicacao-incerta");
                            break;
                        }
                        cercasDelete.put(chave, new CercaDelete(sessao, false, null));
                        evento("REMOVIDO", chunkId + ";" + alvo.id);
                    }
                }
            } finally {
                chunksEmReplicacao.remove(chunkId);
            }
        }
        return removidas;
    }

    private List<ReplicaRegistry.Replica> copiasNaoMortas(ChunkCatalog.Snapshot entrada) {
        if (entrada == null) return List.of();
        return replicas.snapshot().stream()
                .filter(r -> r.state != ReplicaRegistry.State.MORTA && entrada.replicas().contains(r.id))
                .sorted(java.util.Comparator.comparingLong(ReplicaRegistry.Replica::free)
                        .thenComparing(r -> r.id))
                .toList();
    }

    // RECECAO DE MENSAGENS DAS REPLICAS

    private void mensagemReplica(
            String source,
            long sessionId,
            String message) {

        String[] p = message.split(";", -1);

        try {

            // HEARTBEAT

            if ("HB".equals(p[0])) {

                boolean aceite = false;

                if (p.length == 7 && source.equals(p[1])) {

                    try {

                        aceite = replicas.heartbeat(
                                source,
                                sessionId,
                                Long.parseLong(p[2]),
                                Long.parseLong(p[3]),
                                Long.parseLong(p[4]),
                                Integer.parseInt(p[5]),
                                Long.parseLong(p[6]));

                    } catch (NumberFormatException ignored) {
                        // Heartbeat malformado.
                    }
                }

                if (!aceite) {

                    evento("HB_REJEITADO",
                            source + ";"
                                    + sessionId + ";"
                                    + (p.length > 2 ? p[2] : "?"));
                }

                return;


                // INVENTARIO

            } else if ("INVENTARIO".equals(p[0])) {

                receberInventario(
                        source, sessionId, message);


                // ACK

            } else if ("MANIFESTO".equals(p[0]) && emRecuperacao()) {
                receberManifestoRecuperacao(source, sessionId, message);
            } else if ("POSSE".equals(p[0])) {

                if (emRecuperacao()) return;
                receberPosse(source, sessionId, message);

            } else if ("DATA".equals(p[0])) {
                receberData(source, sessionId, message);
            } else if ("ACK".equals(p[0])) {
                if (emRecuperacao()) return;
                if (p.length != 4 || !source.equals(p[1])
                        || !receberAckReparacao(source, sessionId, p[2], p[3])) {
                    evento("ACK-REJEITADO", source + ";formato/id/pendente");
                }
            }

        } catch (Exception ex) {

            try {

                String tipo = switch (p[0]) {

                    case "HB" -> "HB_REJEITADO";

                    case "POSSE" -> "POSSE_ERRO";

                    case "INVENTARIO" -> "INVENTARIO_ERRO";
                    case "DATA" -> "DATA_ERRO";
                    case "MANIFESTO" -> "MANIFESTO_ERRO";

                    default -> "ACK-REJEITADO";
                };

                evento(tipo,
                        source + " " + ex.getMessage());

            } catch (IOException ignored) {
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String token = System.getenv("DISCORD_TOKEN");
        String guildId = System.getenv("GUILD_ID");

        if (token == null || token.isBlank() || guildId == null || guildId.isBlank()) {
            System.err.println("ERRO: Defina as variáveis de ambiente DISCORD_TOKEN e GUILD_ID antes de arrancar.");
            System.exit(1);
        }

        Path pasta = Path.of("dados-lider");
        LeaderBot bot = new LeaderBot(pasta);
        System.out.println("Pasta do líder: " + pasta.toAbsolutePath());

        JDA jda = JDABuilder.createDefault(token).enableIntents(GatewayIntent.MESSAGE_CONTENT).addEventListeners(bot)
                .build();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            jda.shutdownNow();
            try { bot.close(); }
            catch (IOException error) { System.err.println("Fecho do lider: " + error); }
        }, "fecho-lider"));
        jda.awaitReady();

        Guild guild = jda.getGuildById(guildId);
        if (guild != null) {
            guild.updateCommands()
                    .addCommands(
                            Commands.slash("registar", "Regista um novo texto no arquivo").addOption(OptionType.STRING,
                                    "texto", "Texto a registar", true),

                            Commands.slash("estado", "Mostra o estado atual do sistema"),

                            Commands.slash("config", "Configurações do sistema")
                                    .addSubcommands(new SubcommandData("r", "Define o fator de replicação (n)")
                                            .addOption(OptionType.INTEGER, "n", "Número de réplicas", true)),

                            Commands.slash("recuperar", "Recupera registos num intervalo")
                                    .addOption(OptionType.INTEGER, "de", "Índice inicial", true)
                                    .addOption(OptionType.INTEGER, "ate", "Índice final", true),

                            Commands.slash("replica-token", "Gera um token para uma nova réplica"),

                            Commands.slash("replica-remover", "Remove uma réplica do sistema")
                                    .addOption(OptionType.STRING, "id", "Identificador da réplica", true),

                            Commands.slash("rajada", "Envia uma rajada de mensagens de teste")
                                    .addOption(OptionType.INTEGER, "n", "Número de mensagens", true)
                                    .addOption(OptionType.INTEGER, "intervaloms",
                                            "Intervalo entre mensagens em milissegundos", true))
                    .queue();
            System.out.println("Comandos registados com sucesso no servidor: " + guild.getName());
        } else {
            System.err.println("ERRO: Servidor com ID " + guildId + " não encontrado.");
        }
    }

    private boolean temPermissaoAdmin(Member member) {
        if (member == null)
            return false;
        return member.getRoles().stream().anyMatch(role -> role.getName().equals("admin-arquivo"));
    }

    int fatorReplicacaoAtual() { return fatorReplicacao; }

    int quorumAtual() {
        int r = fatorReplicacao;
        return Math.max(settings.writeMinimum(), r / 2 + 1);
    }

    public synchronized void configurarR(int novoR) throws IOException {
        if (novoR < 1) throw new IllegalArgumentException("R deve ser >= 1");
        exigirModoNormal();
        if (encerrando) throw new IOException("Lider em encerramento");
        // O mesmo monitor serializa a mudanca com a decisao de STORE/DELETE e ACK.
        fatorReplicacao = novoR;
    }

    DiscordRespostas.EstadoSistema estadoSistema() {
        List<ChunkCatalog.Snapshot> entradas;
        List<ReplicaRegistry.Replica> fotografia;
        int alvo, quorum, reparacoes;
        long versao;
        boolean recuperacao;
        // Apenas a captura usa os monitores; as contagens e a formatacao sao externas.
        synchronized (this) {
            synchronized (replicas) {
                ChunkCatalog atual = catalogo;
                synchronized (atual) {
                    entradas = atual.all();
                    fotografia = replicas.snapshot();
                    alvo = fatorReplicacao;
                    quorum = quorumAtual();
                    versao = manifestos.versaoAtual();
                    reparacoes = reparacoesEmCurso.size();
                    recuperacao = emRecuperacao();
                }
            }
        }
        Set<String> naoMortas = new HashSet<>();
        for (var r : fotografia)
            if (r.state != ReplicaRegistry.State.MORTA) naoMortas.add(r.id);
        long abaixo = 0, igual = 0, acima = 0, duraveis = 0;
        Map<String, Long> chunksPorReplica = new java.util.HashMap<>();
        for (var e : entradas) {
            for (String id : e.replicas()) chunksPorReplica.merge(id, 1L, Long::sum);
            long n = e.replicas().stream().filter(naoMortas::contains).count();
            if (n < alvo) abaixo++;
            else if (n == alvo) igual++;
            else acima++;
            if (e.durable()) duraveis++;
        }
        List<DiscordRespostas.EstadoReplica> resumo = fotografia.stream()
                .sorted(java.util.Comparator.comparing(r -> r.id))
                .map(r -> new DiscordRespostas.EstadoReplica(r.id, r.state, r.used, r.quota,
                        chunksPorReplica.getOrDefault(r.id, 0L), r.versaoManifesto)).toList();
        return new DiscordRespostas.EstadoSistema(recuperacao, alvo, quorum, versao,
                entradas.size(), duraveis, abaixo, igual, acima, reparacoes, resumo);
    }

    // Chamado apenas depois de deferReply ser reconhecido pelo Discord.
    void submeterRecuperacaoDiscord(long de, long ate,
                                    java.util.function.Consumer<DiscordRespostas.Resposta> responder) {
        if (encerrando) {
            responder.accept(DiscordRespostas.erro("Lider em encerramento."));
            return;
        }
        try {
            executorDiscord.execute(() -> responder.accept(DiscordRespostas.executar(
                    de, ate, this::recuperarDetalhado)));
        } catch (RejectedExecutionException erro) {
            responder.accept(DiscordRespostas.erro(encerrando
                    ? "Lider em encerramento." : "Recuperacoes ocupadas; tenta novamente."));
        }
    }

    private static void falhaEntregaDiscord(InteractionHook hook, Throwable erro) {
        System.err.println("Falha na entrega da resposta Discord: " + erro.getClass().getSimpleName());
        try {
            hook.editOriginal("Nao foi possivel entregar a resposta completa no Discord.")
                    .queue(ignorado -> { }, falha -> System.err.println("Falha ao comunicar erro Discord"));
        } catch (RuntimeException falha) {
            System.err.println("Falha ao comunicar erro Discord");
        }
    }

    private static void enviarRespostaDiscord(InteractionHook hook, DiscordRespostas.Resposta resposta) {
        try {
            var acao = hook.editOriginal(resposta.texto()).setAllowedMentions(List.of());
            if (resposta.anexo() != null)
                acao.setFiles(FileUpload.fromData(resposta.anexo(), resposta.nomeAnexo()));
            acao.queue(ignorado -> { }, erro -> falhaEntregaDiscord(hook, erro));
        } catch (RuntimeException erro) {
            // Inclui rejeicao local por limites de anexos ou interacao expirada.
            falhaEntregaDiscord(hook, erro);
        }
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String comando = event.getName();
        if (encerrando) {
            event.reply("Lider em encerramento.").setEphemeral(true).queue();
            return;
        }
        if (emRecuperacao() && !"estado".equals(comando)) {
            event.reply("Lider em RECUPERACAO: operacao indisponivel.").setEphemeral(true).queue();
            return;
        }

        switch (comando) {
            case "registar" -> {
                String texto = event.getOption("texto").getAsString().trim();
                if (texto.isEmpty()) {
                    event.reply("Erro: O texto a registar não pode estar vazio.").setEphemeral(true).queue();
                    return;
                }
                try {
                    Registo r = registar(event.getUser().getName(), event.getChannel().getName(), texto);
                    event.reply("Registado com LSN " + r.lsn() + ".").queue();
                } catch (IOException | GeneralSecurityException e) {
                    event.reply("Erro ao registar: " + e.getMessage()).setEphemeral(true).queue();
                }
            }

            case "estado" -> {
                var resposta = DiscordRespostas.estado(estadoSistema());
                var acao = event.reply(resposta.texto()).setAllowedMentions(List.of());
                if (resposta.anexo() != null)
                    acao.addFiles(FileUpload.fromData(resposta.anexo(), resposta.nomeAnexo()));
                acao.queue();
            }

            case "config" -> {
                if (!temPermissaoAdmin(event.getMember())) {
                    event.reply("Acesso negado: Apenas membros com o papel `admin-arquivo` podem usar `/config`.")
                            .setEphemeral(true).queue();
                    return;
                }
                if ("r".equals(event.getSubcommandName())) {
                    long n = event.getOption("n").getAsLong();
                    if (n < 1 || n > Integer.MAX_VALUE) {
                        event.reply("Erro: R deve ser um inteiro positivo valido.").setEphemeral(true).queue();
                        return;
                    }
                    try {
                        configurarR((int) n);
                        event.reply("R configurado para " + n + ". O reconciliador converge nas proximas rondas."
                                + (n < settings.writeMinimum() ? " Aviso: R inferior ao minimo W configurado; "
                                + "novos chunks podem nao atingir DURAVEL." : "")).queue();
                    } catch (IOException erro) {
                        event.reply("Nao foi possivel alterar R: " + erro.getMessage()).setEphemeral(true).queue();
                    }
                } else {
                    event.reply("Subcomando desconhecido.").setEphemeral(true).queue();
                }
            }

            case "recuperar" -> {
                long de = event.getOption("de").getAsLong();
                long ate = event.getOption("ate").getAsLong();
                if (de < 1 || ate < de) {
                    event.reply("Erro: Intervalo invalido (`de` >= 1 e `ate` >= `de`).").setEphemeral(true).queue();
                    return;
                }
                // Resposta privada: pode conter o texto integral do arquivo.
                event.deferReply(true).queue(hook -> submeterRecuperacaoDiscord(de, ate,
                                resposta -> enviarRespostaDiscord(hook, resposta)),
                        erro -> System.err.println("Falha ao reconhecer /recuperar: " + erro.getClass().getSimpleName()));
            }

            case "replica-token" -> {
                if (!temPermissaoAdmin(event.getMember())) {
                    event.reply(
                                    "Acesso negado: Apenas membros com o papel `admin-arquivo` podem usar `/replica-token`.")
                            .setEphemeral(true).queue();
                    return;
                }
                event.reply("Token de uso unico (valido por 10 minutos): `" + gerarTokenReplica() + "`")
                        .setEphemeral(true).queue();
            }

            case "replica-remover" -> {
                if (!temPermissaoAdmin(event.getMember())) {
                    event.reply(
                                    "Acesso negado: Apenas membros com o papel `admin-arquivo` podem usar `/replica-remover`.")
                            .setEphemeral(true).queue();
                    return;
                }
                String replicaId = event.getOption("id").getAsString().trim();
                try {
                    if (replicas.remove(replicaId)) {
                        hub.disconnect(replicaId);
                        event.reply("Replica `" + replicaId + "` revogada e desligada.").queue();
                    } else
                        event.reply("Nao existe uma replica com esse ID.").setEphemeral(true).queue();
                } catch (IOException ex) {
                    event.reply("Erro ao revogar: " + ex.getMessage()).setEphemeral(true).queue();
                }
            }

            case "rajada" -> {
                if (!temPermissaoAdmin(event.getMember())) {
                    event.reply("Acesso negado: Apenas membros com o papel `admin-arquivo` podem usar `/rajada`.")
                            .setEphemeral(true).queue();
                    return;
                }
                int n = event.getOption("n").getAsInt();
                int intervaloMs = event.getOption("intervaloms").getAsInt();
                if (n < 1 || intervaloMs < 0) {
                    event.reply("Erro: `n` deve ser >= 1 e `intervaloMs` >= 0.").setEphemeral(true).queue();
                    return;
                }
                String autor = event.getUser().getName();
                String canal = event.getChannel().getName();

                event.reply("Rajada iniciada: " + n + " registos com intervalo de " + intervaloMs + " ms.").queue();
                new Thread(() -> {
                    try {
                        rajada(n, intervaloMs, autor, canal);
                    } catch (Exception e) {
                        System.err.println("Rajada interrompida: " + e);
                    }
                }).start();
            }

            default -> event.reply("Comando desconhecido.").setEphemeral(true).queue();
        }
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {

        if (event.getAuthor().isBot()) {
            return;
        }

        if (event.getChannel().getName().equals("arquivo")) {
            String autor = event.getAuthor().getName();
            String conteudo = event.getMessage().getContentDisplay();
            try {
                Registo r = registar(autor, "arquivo", conteudo);
                event.getChannel().sendMessage("Mensagem de " + autor + " registada com LSN " + r.lsn() + ".").queue();
            } catch (IOException | GeneralSecurityException e) {
                event.getChannel().sendMessage("Erro ao registar: " + e.getMessage()).queue();
            }
        }
    }
}
