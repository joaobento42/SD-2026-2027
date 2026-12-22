package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.LinkedHashSet;

/** Recuperacao parcial de leitura: o unico fornecedor de bytes e FETCH/DATA. */
public final class Recovery {
    public record Intervalo(long de, long ate) { }
    public record Resultado(List<Registo> registos, List<Intervalo> emFalta,
                            List<String> replicasUsadas, List<String> falhasIntegridade) {
        public Resultado {
            registos = List.copyOf(registos);
            emFalta = List.copyOf(emFalta);
            replicasUsadas = List.copyOf(replicasUsadas);
            falhasIntegridade = List.copyOf(falhasIntegridade);
        }
        public boolean completo() { return emFalta.isEmpty(); }
    }
    record Resposta(byte[] claro, boolean integridade, ChunkCrypto.Sealed selado) {
        Resposta(byte[] claro, boolean integridade) { this(claro, integridade, null); }
    }
    interface Transporte {
        List<String> fontes(ChunkCatalog.Snapshot chunk);
        Resposta fetch(String chunkId, String replica) throws IOException, InterruptedException;
        void evento(String tipo, String detalhe) throws IOException, InterruptedException;
        void verificarAtivo() throws InterruptedException;
        default void chunkRecuperado(ChunkCrypto.Sealed selado) throws IOException { }

    }
    private final ChunkCatalog catalogo;
    private final Transporte transporte;

    Recovery(ChunkCatalog catalogo, Transporte transporte) {
        this.catalogo = catalogo;
        this.transporte = transporte;
    }

    public List<Registo> recuperar(long de, long ate) throws IOException, InterruptedException {
        Resultado resultado = recuperarDetalhado(de, ate);
        if (!resultado.completo()) {
            throw new RecuperacaoIncompletaException(resultado);
        }
        return resultado.registos();
    }

    public Resultado recuperarDetalhado(long de, long ate) throws IOException, InterruptedException {
        if (de < 1 || ate < de) throw new IllegalArgumentException("Intervalo LSN invalido");
        TreeMap<Long, Registo> encontrados = new TreeMap<>();
        var usadas = new LinkedHashSet<String>();
        var falhas = new ArrayList<String>();
        try {
            transporte.verificarAtivo();
            for (var chunk : catalogo.chunksEntre(de, ate)) {
                transporte.verificarAtivo();
                for (String replica : transporte.fontes(chunk)) {
                    transporte.verificarAtivo();
                    Resposta resposta = transporte.fetch(chunk.id(), replica);
                    transporte.verificarAtivo();
                    if (resposta == null) continue;
                    if (resposta.integridade()) {
                        falhas.add(chunk.id() + ";" + replica);
                        continue;
                    }
                    List<Registo> lidos;
                    try {
                        lidos = lerChunk(chunk, resposta.claro());
                    } catch (IOException | RuntimeException invalido) {
                        transporte.evento("ERRO", chunk.id() + ";" + replica + ";formato-chunk");
                        continue;
                    }
                    // Validar todos antes de incorporar um unico registo do chunk.
                    for (Registo r : lidos) {
                        if (r.lsn() < de || r.lsn() > ate) continue;
                        Registo anterior = encontrados.get(r.lsn());
                        if (anterior != null && !anterior.equals(r))
                            throw new IOException("LSN conflitante: " + r.lsn());
                    }
                    for (Registo r : lidos)
                        if (r.lsn() >= de && r.lsn() <= ate) encontrados.putIfAbsent(r.lsn(), r);
                    usadas.add(replica);
                    break;
                }
            }
            List<Intervalo> emFalta = lacunas(de, ate, encontrados);
            for (Intervalo i : emFalta) {
                transporte.verificarAtivo();
                transporte.evento("ERRO", "LSN_EM_FALTA;" + i.de() + ";" + i.ate());
            }
            transporte.verificarAtivo();
            return new Resultado(new ArrayList<>(encontrados.values()), emFalta,
                    new ArrayList<>(usadas), falhas);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw error;
        }
    }

    /** Recuperacao total: todos os chunks devem ser recuperados, sem mascarar lacunas. */
    List<Registo> recuperarTudo() throws IOException, InterruptedException {
        List<Registo> registos = new ArrayList<>();
        long seguinte = 1;
        try {
            var chunks = catalogo.all().stream().sorted(java.util.Comparator
                    .comparingLong(ChunkCatalog.Snapshot::from).thenComparing(ChunkCatalog.Snapshot::id)).toList();
            for (var chunk : chunks) {
                transporte.verificarAtivo();
                if (chunk.from() != seguinte || chunk.to() == Long.MAX_VALUE) {
                    transporte.evento("ERRO", "LSN_INCONSISTENTE;" + chunk.id());
                    throw new IOException("Intervalos do manifesto nao consecutivos");
                }
                boolean obtido = false;
                for (String replica : transporte.fontes(chunk)) {
                    transporte.verificarAtivo();
                    Resposta resposta = transporte.fetch(chunk.id(), replica);
                    transporte.verificarAtivo();
                    if (resposta == null || resposta.integridade()) continue;
                    List<Registo> lidos;
                    try {
                        if (resposta.selado() == null || resposta.selado().ciphertext().length != chunk.size())
                            throw new IOException("Tamanho cifrado invalido");
                        lidos = lerChunk(chunk, resposta.claro());
                    } catch (IOException | RuntimeException invalido) {
                        transporte.evento("ERRO", chunk.id() + ";" + replica + ";formato-chunk");
                        continue;
                    }
                    transporte.chunkRecuperado(resposta.selado());
                    registos.addAll(lidos);
                    obtido = true;
                    break;
                }
                if (!obtido) {
                    transporte.evento("ERRO", "LSN_EM_FALTA;" + chunk.from() + ";" + chunk.to());
                    throw new IOException("Chunk indisponivel: " + chunk.id());
                }
                seguinte = chunk.to() + 1;
            }
            transporte.verificarAtivo();
            return List.copyOf(registos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    private static List<Registo> lerChunk(ChunkCatalog.Snapshot chunk, byte[] claro) throws IOException {
        if (claro == null || claro.length < 4) throw new IOException("Chunk truncado");
        int n = ByteBuffer.wrap(claro).getInt();
        // Cada registo tem pelo menos 28 bytes (2 longs e 3 comprimentos).
        if (n <= 0 || n > (claro.length - 4) / 28
                || chunk.to() - chunk.from() != n - 1L)
            throw new IOException("Contagem de registos invalida");
        // Verificar os comprimentos antes de Chunk.ler alocar arrays.
        ByteBuffer b = ByteBuffer.wrap(claro);
        b.getInt();
        for (int i = 0; i < n; i++) {
            if (b.remaining() < 16) throw new IOException("Registo truncado");
            b.getLong(); b.getLong();
            for (int j = 0; j < 3; j++) {
                if (b.remaining() < 4) throw new IOException("Campo truncado");
                int tamanho = b.getInt();
                if (tamanho < 0 || tamanho > b.remaining()) throw new IOException("Campo invalido");
                b.position(b.position() + tamanho);
            }
        }
        while (b.hasRemaining()) if (b.get() != 0) throw new IOException("Padding invalido");
        List<Registo> lidos = Chunk.ler(claro);
        for (int i = 0; i < n; i++)
            if (lidos.get(i).lsn() != chunk.from() + i) throw new IOException("LSN fora do catalogo");
        return lidos;
    }

    private static List<Intervalo> lacunas(long de, long ate, TreeMap<Long, Registo> encontrados) {
        List<Intervalo> faltam = new ArrayList<>();
        long seguinte = de;
        for (long lsn : encontrados.keySet()) {
            if (lsn > seguinte) faltam.add(new Intervalo(seguinte, lsn - 1));
            if (lsn == ate) return faltam;
            seguinte = lsn + 1;
        }
        faltam.add(new Intervalo(seguinte, ate));
        return faltam;
    }
}
