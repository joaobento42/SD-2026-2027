package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.function.LongSupplier;

/** Catalogo de trabalho e janela de inventarios exclusivos da recuperacao. */
final class PreparacaoRecuperacao {
    enum Estado { ABERTA, APLICANDO, CONCLUIDA, FALHOU }
    record Sessao(String replica, long id) {}
    record Desconhecido(String replica, long sessao, String chunkId) {}
    record Inventario(Sessao sessao, List<String> chunks) {
        Inventario { chunks = List.copyOf(chunks); }
    }

    private final String pedido = UUID.randomUUID().toString();
    private final LongSupplier relogio;
    private final long limite;
    private final Path pasta;
    private final ChunkCatalog catalogo;
    private final byte[] original;
    private final Set<Sessao> tentadas = new HashSet<>();
    private final Set<Sessao> solicitadas = new HashSet<>();
    private final Map<Sessao, Inventario> respostas = new HashMap<>();
    private Estado estado = Estado.ABERTA;
    private List<Desconhecido> desconhecidos = List.of();

    PreparacaoRecuperacao(Path pasta, ChunkCatalog catalogo, byte[] manifesto,
                          long duracaoNanos, LongSupplier relogio) throws IOException {
        if (duracaoNanos <= 0) throw new IllegalArgumentException("Janela invalida");
        this.pasta = Objects.requireNonNull(pasta);
        this.catalogo = Objects.requireNonNull(catalogo);
        this.relogio = Objects.requireNonNull(relogio);
        // Apenas o catalogo da pasta temporaria e fornecido pelo LeaderBot.
        catalogo.deManifesto(manifesto);
        this.original = catalogo.paraManifesto();
        this.limite = relogio.getAsLong() + duracaoNanos;
    }

    String pedido() { return pedido; }
    synchronized Estado estado() { return estado; }
    synchronized boolean aberta() { return estado == Estado.ABERTA && relogio.getAsLong() - limite < 0; }
    synchronized boolean solicitar(String replica, long sessao) {
        Sessao s = new Sessao(replica, sessao);
        if (!aberta() || sessao <= 0 || !tentadas.add(s)) return false;
        solicitadas.add(s);
        return true;
    }
    synchronized void falhaEnvio(String replica, long sessao) {
        if (estado != Estado.ABERTA) return;
        Sessao s = new Sessao(replica, sessao);
        solicitadas.remove(s);
        respostas.remove(s);
    }
    synchronized boolean aceitar(String replica, long sessao, Wire.InventarioMessage m) {
        Sessao s = new Sessao(replica, sessao);
        if (!aberta() || !pedido.equals(m.pedido()) || !replica.equals(m.replica())
                || !solicitadas.contains(s)) return false;
        return respostas.putIfAbsent(s, new Inventario(s, m.chunkIds())) == null;
    }

    // Chamado sob o registry; captura as sessoes atuais e fecha atomicamente a janela.
    synchronized Optional<List<Inventario>> fechar(Map<String, Long> sessoes) {
        if (estado != Estado.ABERTA || aberta()) return Optional.empty();
        estado = Estado.APLICANDO;
        List<Inventario> lote = respostas.values().stream()
                .filter(i -> Objects.equals(sessoes.get(i.sessao().replica()), i.sessao().id()))
                .sorted(Comparator.comparing(i -> i.sessao().replica()))
                .toList();
        respostas.clear(); solicitadas.clear();
        return Optional.of(lote);
    }

    // Sem locks do lider/registry: construir o lote numa segunda pasta temporaria,
    // depois trocar atomicamente apenas o catalogo de preparacao, nunca o definitivo.
    void aplicar(List<Inventario> lote) throws IOException {
        try {
            Path trabalho = Files.createTempDirectory(pasta, "inventarios-");
            ChunkCatalog copia = new ChunkCatalog(trabalho);
            copia.deManifesto(original);
            List<Desconhecido> novos = new ArrayList<>();
            for (Inventario i : lote) {
                for (String id : i.chunks().stream().sorted().toList()) {
                    if (Thread.currentThread().isInterrupted()) throw new IOException("Preparacao interrompida");
                    if (!copia.adicionarReplica(id, i.sessao().replica()))
                        novos.add(new Desconhecido(i.sessao().replica(), i.sessao().id(), id));
                }
            }
            if (Thread.currentThread().isInterrupted()) throw new IOException("Preparacao interrompida");
            catalogo.deManifesto(copia.paraManifesto());
            synchronized (this) {
                desconhecidos = List.copyOf(novos);
                estado = Estado.CONCLUIDA;
            }
        } catch (IOException | RuntimeException e) {
            synchronized (this) { estado = Estado.FALHOU; }
            throw e;
        }
    }
    synchronized List<Desconhecido> desconhecidos() { return desconhecidos; }
}
