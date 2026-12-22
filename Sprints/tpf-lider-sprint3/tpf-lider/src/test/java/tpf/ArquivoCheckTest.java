package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static tpf.ArquivoCheck.Categoria.*;

class ArquivoCheckTest {
    @TempDir Path pasta;
    private static final String A = "a".repeat(64);
    private static final String B = "b".repeat(64);
    private static final String INSTANTE = "2026-12-01T10:00:00Z;";

    private static String registo(long lsn) {
        return lsn + ";1234;autor;canal;" + Base64.getEncoder().encodeToString(
                ("registo " + lsn).getBytes(StandardCharsets.UTF_8));
    }

    private static String selado(String id, long de, long ate) {
        return INSTANTE + "SELADO;chunkId=" + id + ",lsn=" + de + "-" + ate
                + ",tamanho=1024,motivo=tempo";
    }

    private static String duravel(String id) { return INSTANTE + "DURAVEL;" + id; }

    private Path gravar(String nome, String... linhas) throws IOException {
        return Files.write(pasta.resolve(nome), List.of(linhas), StandardCharsets.UTF_8);
    }

    @Test
    void separaAsTresCategoriasEIgnoraLsnNovos() throws IOException {
        Path ref = gravar("ref.log", registo(1), registo(2), registo(3), registo(4), registo(5));
        Path fim = gravar("final.log", registo(1), registo(6));
        Path ev = gravar("eventos.txt", selado(A, 1, 2), duravel(A), selado(B, 3, 4));
        var r = ArquivoCheck.analisarDurabilidade(ref, fim, ev, true);
        assertTrue(r.conclusiva());
        assertEquals(1, r.presentes());
        assertEquals(List.of(new ArquivoCheck.Perda(2, DURAVEL_PERDIDO),
                new ArquivoCheck.Perda(3, SELADO_SEM_DURAVEL),
                new ArquivoCheck.Perda(4, SELADO_SEM_DURAVEL),
                new ArquivoCheck.Perda(5, NUNCA_SELADO)), r.perdas());
        assertTrue(ArquivoCheck.relatorioDurabilidade(r).contains("VIOLAÇÃO DE DURABILIDADE"));
    }

    @Test
    void semEventosNaoClassificaAusenciaComoNuncaSelado() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1)),
                gravar("final.log"), pasta.resolve("ausente.txt"), true);
        assertTrue(r.comparacaoDisponivel());
        assertFalse(r.conclusiva());
        assertEquals(1, r.contar(INCONCLUSIVO));
        assertEquals(0, r.contar(NUNCA_SELADO));
        assertTrue(ArquivoCheck.relatorioDurabilidade(r).contains("não prova"));
    }

    @Test
    void logParcialConfirmaPositivosMasNaoAusenciaDeEventos() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1), registo(2), registo(3)),
                gravar("final.log"), gravar("eventos.txt", selado(A, 1, 1), duravel(A), selado(B, 2, 2)), false);
        assertFalse(r.conclusiva());
        assertEquals(1, r.contar(DURAVEL_PERDIDO));
        assertEquals(2, r.contar(INCONCLUSIVO));
        assertEquals(0, r.contar(SELADO_SEM_DURAVEL));
    }

    @Test
    void eventosMalformadosImpedemInferenciasNegativas() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1), registo(2)),
                gravar("final.log"), gravar("eventos.txt", selado(A, 1, 1), INSTANTE + "DURAVEL;"), true);
        assertFalse(r.evidenciasCompletas());
        assertEquals(2, r.contar(INCONCLUSIVO));
        assertFalse(r.avisos().isEmpty());
    }

    @Test
    void duravelSemSeladoNaoPermiteMapearLsn() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1)),
                gravar("final.log"), gravar("eventos.txt", duravel(A)), true);
        assertEquals(1, r.contar(INCONCLUSIVO));
        assertFalse(r.conclusiva());
    }

    @Test
    void intervalosSobrepostosSaoAmbiguos() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(2)),
                gravar("final.log"), gravar("eventos.txt", selado(A, 1, 2), duravel(A), selado(B, 2, 3)), true);
        assertEquals(1, r.contar(INCONCLUSIVO));
        assertFalse(r.conclusiva());
    }

    @Test
    void semLogFinalNaoInventaPerdas() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1)),
                pasta.resolve("ausente.log"), gravar("eventos.txt"), true);
        assertFalse(r.comparacaoDisponivel());
        assertFalse(r.conclusiva());
        assertEquals(-1, r.totalFinal());
        assertTrue(ArquivoCheck.relatorioDurabilidade(r).contains("Contagens indisponíveis"));
    }

    @Test
    void lsnReutilizadoNaoContaComoRegistoRecuperado() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1)),
                gravar("final.log", "1;5678;autor;canal;eA=="), gravar("eventos.txt"), true);
        assertEquals(0, r.presentes());
        assertEquals(List.of(1L), r.lsnReutilizados());
        assertFalse(r.conclusiva());
    }

    @Test
    void semPerdasMantemOsFicheirosIntactos() throws IOException {
        Path ref = gravar("ref.log", registo(1));
        Path fim = gravar("final.log", registo(1));
        Path ev = gravar("eventos.txt", selado(A, 1, 1), duravel(A));
        byte[] antesRef = Files.readAllBytes(ref), antesFim = Files.readAllBytes(fim), antesEv = Files.readAllBytes(ev);
        var r = ArquivoCheck.analisarDurabilidade(ref, fim, ev, true);
        assertTrue(r.conclusiva());
        assertEquals(0, r.perdas().size());
        assertArrayEquals(antesRef, Files.readAllBytes(ref));
        assertArrayEquals(antesFim, Files.readAllBytes(fim));
        assertArrayEquals(antesEv, Files.readAllBytes(ev));
    }

    @Test
    void logComLsnDuplicadoNaoProduzResultadoFicticio() throws IOException {
        var r = ArquivoCheck.analisarDurabilidade(gravar("ref.log", registo(1), registo(1)),
                gravar("final.log"), gravar("eventos.txt"), true);
        assertFalse(r.comparacaoDisponivel());
        assertFalse(r.conclusiva());
    }

    private Path replica(String id) throws IOException {
        Path base = pasta.resolve("dados-replica-" + id);
        Files.createDirectories(base.resolve("chunks"));
        return base;
    }

    private static String hash(byte[] bytes) throws Exception {
        return java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static void copia(Path replica, String id, byte[] bytes, boolean hdr) throws IOException {
        Files.write(replica.resolve("chunks").resolve(id + ".bin"), bytes);
        if (hdr) Files.writeString(replica.resolve("chunks").resolve(id + ".hdr"), "cabecalho");
    }

    private static String entrada(String id, long lsn, int tamanho, String replicas, String gs) {
        return id + ";" + lsn + ";" + lsn + ";" + tamanho + ";" + replicas + ";DURAVEL;" + gs;
    }

    @Test
    void replicacaoDistingueAusentesNaoCatalogadasECorrompidas() throws Exception {
        byte[] dados = {1, 2, 3};
        String id = hash(dados);
        Path cat = gravar("catalogo.txt", "GERACAO;3", entrada(id, 1, 3, "A,B,C", "1,2,3"));
        Path a = replica("A"), b = replica("B"), c = replica("C"), d = replica("D");
        copia(a, id, dados, true);
        copia(b, id, new byte[]{9, 2, 3}, true);
        copia(d, id, dados, true);
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(a, b, c, d), 3);
        var chunk = r.chunks().get(0);
        assertTrue(r.conclusiva());
        assertEquals(java.util.Set.of("A", "B", "C"), chunk.catalogadas());
        assertEquals(java.util.Set.of("A", "B", "D"), chunk.fisicas());
        assertEquals(java.util.Set.of("A", "D"), chunk.validas());
        assertEquals(java.util.Set.of("C"), chunk.ausentes());
        assertEquals(java.util.Set.of("D"), chunk.naoCatalogadas());
        assertEquals(java.util.Set.of("B"), chunk.corrompidas());
        assertEquals(new ArquivoCheck.Contagens(0, 1, 0), r.catalogadas());
        assertEquals(new ArquivoCheck.Contagens(0, 1, 0), r.fisicas());
        assertEquals(new ArquivoCheck.Contagens(1, 0, 0), r.validas());
    }

    @Test
    void replicacaoContaAbaixoIgualAcimaNasTresPerspetivas() throws Exception {
        byte[] x = {1}, y = {2}, z = {3};
        String ix = hash(x), iy = hash(y), iz = hash(z);
        Path cat = gravar("catalogo.txt", "GERACAO;6", entrada(ix, 1, 1, "A", "1"),
                entrada(iy, 2, 1, "A,B", "2,3"), entrada(iz, 3, 1, "A,B,C", "4,5,6"));
        Path a = replica("A"), b = replica("B"), c = replica("C");
        copia(a, ix, x, true);
        for (Path p : List.of(a, b)) copia(p, iy, y, true);
        for (Path p : List.of(a, b, c)) copia(p, iz, z, true);
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(c, b, a), 2);
        var esperado = new ArquivoCheck.Contagens(1, 1, 1);
        assertEquals(esperado, r.catalogadas());
        assertEquals(esperado, r.fisicas());
        assertEquals(esperado, r.validas());
        assertTrue(ArquivoCheck.relatorioReplicacao(r).contains("Hash válido + .hdr observado: 1 / 1 / 1"));
    }

    @Test
    void replicacaoSemHdrPresenteMasNaoUtil() throws Exception {
        byte[] dados = {4}; String id = hash(dados);
        Path cat = gravar("catalogo.txt", "GERACAO;1", entrada(id, 1, 1, "A", "1"));
        Path a = replica("A"); copia(a, id, dados, false);
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(a), 1);
        assertEquals(java.util.Set.of("A"), r.chunks().get(0).fisicas());
        assertEquals(java.util.Set.of("A"), r.chunks().get(0).semCabecalho());
        assertTrue(r.chunks().get(0).validas().isEmpty());
        assertTrue(r.chunks().get(0).corrompidas().isEmpty());
    }

    @Test
    void replicacaoOrfaosSaoDetalhadosMasNaoInflacionamTotais() throws Exception {
        byte[] dados = {5}, orfao = {6}; String id = hash(dados), oid = hash(orfao);
        Path cat = gravar("catalogo.txt", "GERACAO;0", entrada(id, 1, 1, "", ""));
        Path a = replica("A"); copia(a, oid, orfao, true);
        Files.write(a.resolve("manifesto.bin"), dados);
        Files.write(a.resolve("chunks").resolve(id + ".hdr"), dados);
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(a), 1);
        assertEquals(2, r.chunks().size());
        var desconhecido = r.chunks().stream().filter(c -> !c.conhecido()).findFirst().orElseThrow();
        assertEquals(oid, desconhecido.chunkId());
        assertEquals(java.util.Set.of("A"), desconhecido.naoCatalogadas());
        assertEquals(new ArquivoCheck.Contagens(1, 0, 0), r.fisicas());
        assertEquals(new ArquivoCheck.Contagens(1, 0, 0), r.validas());
    }

    @Test
    void replicacaoPastaNaoInspecionadaNaoProvaAusencia() throws Exception {
        byte[] dados = {7}; String id = hash(dados);
        Path cat = gravar("catalogo.txt", "GERACAO;2", entrada(id, 1, 1, "A,B", "1,2"));
        Path a = replica("A"); copia(a, id, dados, true);
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(a, pasta.resolve("dados-replica-B")), 2);
        assertFalse(r.conclusiva());
        assertEquals(java.util.Set.of("B"), r.chunks().get(0).naoObservadas());
        assertTrue(r.chunks().get(0).ausentes().isEmpty());
        assertTrue(ArquivoCheck.relatorioReplicacao(r).contains("INCONCLUSIVA"));
    }

    @Test
    void replicacaoFormatoAntigoNaoMigraNemAlteraFicheiros() throws Exception {
        byte[] dados = {8}; String id = hash(dados);
        Path cat = gravar("catalogo.txt", id + ";1;1;1;A;DURAVEL");
        Path a = replica("A"); copia(a, id, dados, true);
        java.util.Map<Path, byte[]> antes = new java.util.HashMap<>();
        try (var files = Files.walk(pasta)) {
            for (Path p : files.filter(Files::isRegularFile).toList()) antes.put(p, Files.readAllBytes(p));
        }
        var r = ArquivoCheck.analisarReplicacao(cat, List.of(a), 1);
        assertEquals(new ArquivoCheck.Contagens(0, 1, 0), r.validas());
        try (var files = Files.walk(pasta)) {
            assertEquals(antes.keySet(), new java.util.HashSet<>(files.filter(Files::isRegularFile).toList()));
        }
        for (var e : antes.entrySet()) assertArrayEquals(e.getValue(), Files.readAllBytes(e.getKey()));
    }

    @Test
    void replicacaoRejeitaCatalogoInvalidoEReplicaDuplicada() throws Exception {
        byte[] dados = {9}; String id = hash(dados);
        Path cat = gravar("catalogo.txt", "GERACAO;1", entrada(id, 1, 1, "A,B", "1,1"));
        Path a = replica("A");
        assertThrows(IOException.class, () -> ArquivoCheck.analisarReplicacao(cat, List.of(a), 1));
        gravar("catalogo.txt", "GERACAO;1", entrada(id, 1, 1, "A", "1"));
        assertThrows(IOException.class, () -> ArquivoCheck.analisarReplicacao(cat, List.of(a, a), 1));
        assertThrows(IllegalArgumentException.class, () -> ArquivoCheck.analisarReplicacao(cat, List.of(a), 0));
    }

    private static void quota(Path replica, long bytes) throws IOException {
        Files.writeString(replica.resolve("quota-bytes.txt"), bytes + "\n", StandardCharsets.US_ASCII);
    }

    private static void bin(Path replica, byte[] bytes, boolean hdr) throws Exception {
        String id = hash(bytes);
        copia(replica, id, bytes, hdr);
    }

    @Test
    void ocupacaoSeparaBytesOperacionaisFisicosCabecalhosEOutros() throws Exception {
        Path a = replica("A");
        quota(a, 10);
        bin(a, new byte[]{1, 2}, true);
        byte[] corrupto = {3, 4};
        String idCorrupto = hash(corrupto);
        copia(a, idCorrupto, new byte[]{3, 4, 5}, true);
        bin(a, new byte[]{6, 7, 8}, false);
        bin(a, new byte[]{9, 10, 11, 12, 13}, true);
        Files.writeString(a.resolve("manifesto.bin"), "m", StandardCharsets.US_ASCII);

        var r = ArquivoCheck.analisarOcupacao(List.of(a));
        var medicao = r.replicas().get(0);
        assertTrue(r.conclusiva());
        assertEquals(7, medicao.bytesOperacionais().orElseThrow());
        assertEquals(10, medicao.quotaBytes().orElseThrow());
        assertEquals(70.0, medicao.percentagem().orElseThrow(), 0.0001);
        assertEquals(13, medicao.bytesBinFisicos().orElseThrow());
        assertEquals(3L * "cabecalho".length(), medicao.bytesCabecalhos().orElseThrow());
        assertEquals(1 + Files.size(a.resolve("quota-bytes.txt")),
                medicao.bytesOutros().orElseThrow());
    }

    @Test
    void ocupacaoCalculaDesvioPadraoPopulacionalEPermiteMaisDeCemPorCento() throws Exception {
        Path a = replica("A"), b = replica("B");
        Files.createDirectories(b.resolve("chunks"));
        quota(a, 10);
        quota(b, 20);
        bin(a, new byte[8], true);
        bin(b, new byte[6], true);
        var r = ArquivoCheck.analisarOcupacao(List.of(a, b));
        assertEquals(25.0, r.desvioPadraoPercentagens().orElseThrow(), 0.0001);

        Path c = replica("C");
        quota(c, 10);
        bin(c, new byte[12], true);
        var acima = ArquivoCheck.analisarOcupacao(List.of(c));
        assertEquals(120.0, acima.replicas().get(0).percentagem().orElseThrow(), 0.0001);
    }

    @Test
    void ocupacaoSemQuotaOuComPastaIncompletaEParcialSemEscreverMetadata() throws Exception {
        Path a = replica("A");
        bin(a, new byte[]{1}, true);
        Path quota = a.resolve("quota-bytes.txt");
        var r = ArquivoCheck.analisarOcupacao(List.of(a));
        assertFalse(r.conclusiva());
        assertTrue(r.desvioPadraoPercentagens().isEmpty());
        assertTrue(r.replicas().get(0).quotaBytes().isEmpty());
        assertFalse(Files.exists(quota));
        assertTrue(ArquivoCheck.relatorioOcupacao(r).contains("PARCIAL"));
    }

    private static String estadoMorta(String replica, String instante) {
        return instante + ";ESTADO;ESTADO " + replica + " VIVA -> MORTA";
    }

    private String snapshotMorta(String replica, String instante, String... chunks) {
        return instante + ";REPLICA_MORTA;" + replica + ";" + String.join(",", chunks);
    }

    private static String cicloInicio(String pedido, String chunk, String instante) {
        return instante + ";REPARACAO_INICIO;" + pedido + ";" + chunk;
    }

    private static String cicloStore(String pedido, String chunk, String origem, String destino, String instante) {
        return instante + ";REPARACAO_STORE;" + pedido + ";" + chunk + ";" + origem + ";" + destino;
    }

    private static String cicloAck(String pedido, String chunk, String destino, String instante) {
        return instante + ";REPARACAO_ACK;" + pedido + ";" + chunk + ";" + destino;
    }

    private static String cicloFim(String pedido, String chunk, String resultado, String instante) {
        return instante + ";REPARACAO_FIM;" + pedido + ";" + chunk + ";" + resultado;
    }

    @Test
    void reparacoesCorrelacionamCicloMultiplosDestinosEContamChunksDistintos() throws Exception {
        String t0 = "2026-12-01T10:00:00Z";
        String t1 = "2026-12-01T10:00:01Z";
        String t2 = "2026-12-01T10:00:02Z";
        String t3 = "2026-12-01T10:00:03Z";
        String t4 = "2026-12-01T10:00:04Z";
        String id = "c".repeat(64), id2 = "d".repeat(64);
        Path eventos = gravar("eventos-lider.txt",
                estadoMorta("A", t0),
                snapshotMorta("A", t0, id, id2),
                cicloInicio("p1", id, t1),
                cicloStore("p1", id, "B", "C", t1),
                cicloAck("p1", id, "C", t2),
                t2 + ";REPARACAO;" + id + ";B;C",
                cicloStore("p1", id, "B", "D", t2),
                cicloAck("p1", id, "D", t3),
                t3 + ";REPARACAO;" + id + ";B;D",
                cicloFim("p1", id, "COMPLETA", t3),
                cicloInicio("p2", id, t3),
                cicloStore("p2", id, "C", "E", t3),
                cicloAck("p2", id, "E", t4),
                t4 + ";REPARACAO;" + id + ";C;E",
                cicloFim("p2", id, "COMPLETA", t4));
        Path falhas = gravar("falhas.txt", "A;2026-12-01T09:59:59Z");
        var r = ArquivoCheck.analisarReparacoes(pasta, falhas);
        var f = r.falhas().get(0);
        assertTrue(r.conclusiva());
        assertEquals(Duration.ofSeconds(1), f.tempoDeteccao().orElseThrow());
        assertEquals(Duration.ofSeconds(1), f.atrasoReparacao().orElseThrow());
        assertEquals(Duration.ofSeconds(3), f.duracaoReparacoes().orElseThrow());
        assertEquals(t4, f.ultimoAck().orElseThrow().toString());
        assertEquals(Set.of(id), f.chunksReparados());
        assertTrue(ArquivoCheck.relatorioReparacoes(r).contains("chunks reparados 1"));
    }

    @Test
    void reparacoesFalhaFetchEEventosIncompletosNaoInventamAcks() throws Exception {
        String t0 = "2026-12-01T10:00:00Z";
        String t1 = "2026-12-01T10:00:01Z";
        String id = "e".repeat(64);
        gravar("eventos-lider.txt", estadoMorta("A", t0), snapshotMorta("A", t0, id),
                cicloInicio("p1", id, t1), cicloFim("p1", id, "FALHADA", t1));
        Path falhas = gravar("falhas.txt", "A;2026-12-01T09:59:59Z");
        var falhada = ArquivoCheck.analisarReparacoes(pasta, falhas);
        assertTrue(falhada.conclusiva());
        assertTrue(falhada.falhas().get(0).chunksReparados().isEmpty());
        assertTrue(falhada.falhas().get(0).primeiraReparacao().isPresent());

        gravar("eventos-lider.txt", estadoMorta("A", t0), snapshotMorta("A", t0, id),
                cicloInicio("p2", id, t1));
        var incompleta = ArquivoCheck.analisarReparacoes(pasta, falhas);
        assertFalse(incompleta.conclusiva());
        assertFalse(incompleta.falhas().get(0).conclusiva());
    }

    @Test
    void reparacoesParciaisContamApenasOsChunksComAck() throws Exception {
        String t0 = "2026-12-01T10:00:00Z", t1 = "2026-12-01T10:00:01Z";
        String id = "a".repeat(64), id2 = "b".repeat(64);
        gravar("eventos-lider.txt",
                estadoMorta("A", t0), snapshotMorta("A", t0, id, id2),
                cicloInicio("p1", id, t1),
                cicloStore("p1", id, "C", "D", t1),
                cicloAck("p1", id, "D", t1),
                t1 + ";REPARACAO;" + id + ";C;D",
                cicloStore("p1", id, "C", "E", t1),
                cicloFim("p1", id, "PARCIAL", t1));
        Path falhas = gravar("falhas.txt", "A;2026-12-01T09:59:59Z");
        var r = ArquivoCheck.analisarReparacoes(pasta, falhas);
        assertTrue(r.conclusiva());
        assertEquals(Set.of(id), r.falhas().get(0).chunksReparados());
        assertEquals(1, r.falhas().get(0).chunksReparados().size());
    }

    @Test
    void reparacoesAssociamFalhasSucessivasDaMesmaReplicaPorJanelasTemporais() throws Exception {
        String t0 = "2026-12-01T10:00:00Z";
        String t0a = "2026-12-01T10:00:00.100Z";
        String t0b = "2026-12-01T10:00:00.200Z";
        String t1 = "2026-12-01T10:00:01Z";
        String t2 = "2026-12-01T10:00:02Z";
        String t3 = "2026-12-01T10:00:03Z";
        String t4 = "2026-12-01T10:00:04Z";
        String a = "1".repeat(64), b = "2".repeat(64);
        gravar("eventos-lider.txt",
                estadoMorta("A", t0), snapshotMorta("A", t0, a),
                cicloInicio("p1", a, t0a),
                cicloStore("p1", a, "C", "D", t0a),
                cicloAck("p1", a, "D", t0b),
                t0b + ";REPARACAO;" + a + ";C;D",
                cicloFim("p1", a, "COMPLETA", t0b),
                t1 + ";REGRESSO;A",
                estadoMorta("A", t2), snapshotMorta("A", t2, b),
                cicloInicio("p2", b, t3),
                cicloStore("p2", b, "C", "D", t3),
                cicloAck("p2", b, "D", t4),
                t4 + ";REPARACAO;" + b + ";C;D",
                cicloFim("p2", b, "COMPLETA", t4));
        Path falhas = gravar("falhas.txt", "A;2026-12-01T09:59:59Z",
                "A;2026-12-01T10:00:01.500Z");
        var r = ArquivoCheck.analisarReparacoes(pasta, falhas);
        assertTrue(r.conclusiva());
        assertEquals(2, r.falhas().size());
        assertEquals(Set.of(a), r.falhas().get(0).chunksReparados());
        assertEquals(Set.of(b), r.falhas().get(1).chunksReparados());
    }

    @Test
    void reparacoesSobrepostasEntreFalhasFicamInconclusivas() throws Exception {
        String t0 = "2026-12-01T10:00:00Z";
        String t1 = "2026-12-01T10:00:01Z";
        String t2 = "2026-12-01T10:00:02Z";
        String t3 = "2026-12-01T10:00:03Z";
        String id = "f".repeat(64);
        gravar("eventos-lider.txt",
                estadoMorta("A", t0), snapshotMorta("A", t0, id),
                estadoMorta("B", t1), snapshotMorta("B", t1, id),
                cicloInicio("p1", id, t2),
                cicloStore("p1", id, "C", "D", t2),
                cicloAck("p1", id, "D", t3),
                t3 + ";REPARACAO;" + id + ";C;D",
                cicloFim("p1", id, "COMPLETA", t3));
        Path falhas = gravar("falhas.txt", "A;2026-12-01T09:59:59Z",
                "B;2026-12-01T10:00:00Z");
        var r = ArquivoCheck.analisarReparacoes(pasta, falhas);
        assertFalse(r.conclusiva());
        assertTrue(r.falhas().stream().allMatch(f -> !f.conclusiva()));
        assertTrue(r.falhas().stream().allMatch(f -> f.chunksReparados().isEmpty()));
    }

    private static String registoComTexto(long lsn, String autor, String canal, String texto) {
        return lsn + ";1234;" + autor + ";" + canal + ";"
                + Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void zeroKnowledgePesquisaNoveCaracteresMasNaoOito() throws Exception {
        Path a = replica("A");
        Path ficheiro = a.resolve("chunks").resolve("dados.bin");
        Files.write(ficheiro, "abcdefgh".getBytes(StandardCharsets.UTF_8));
        Path log = gravar("registos.log", registoComTexto(1, "autor", "canal", "abcdefgh"));
        var oito = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertTrue(oito.conclusiva());
        assertEquals(0, oito.sequenciasPesquisadas());
        assertTrue(oito.ocorrencias().isEmpty());

        log = gravar("registos.log", registoComTexto(1, "autor", "canal", "abcdefghi"));
        Files.write(ficheiro, "xxabcdefghi".getBytes(StandardCharsets.UTF_8));
        var nove = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertTrue(nove.conclusiva());
        assertEquals(1, nove.ocorrencias().size());
        assertEquals(2, nove.ocorrencias().get(0).offsetBytes());
        assertEquals(List.of(1L), nove.ocorrencias().get(0).lsnReferencias());
        assertFalse(ArquivoCheck.relatorioZeroKnowledge(nove).contains("abcdefghi"));
    }

    @Test
    void zeroKnowledgeDetetaUtf8AcentuadoEmFicheiroBinario() throws Exception {
        Path a = replica("A");
        String texto = "áéíóúêãçx";
        Path bin = a.resolve("chunks").resolve("copia.bin");
        byte[] conteudo = texto.getBytes(StandardCharsets.UTF_8);
        Files.write(bin, conteudo);
        Path log = gravar("registos.log", registoComTexto(7, "autor", "canal", texto));
        var r = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertTrue(r.conclusiva());
        assertEquals(1, r.ocorrencias().size());
        assertEquals(List.of(7L), r.ocorrencias().get(0).lsnReferencias());
        assertTrue(r.ocorrencias().get(0).ficheiro().endsWith("copia.bin"));
    }

    @Test
    void zeroKnowledgeInspecionaTambemFicheirosForaDeChunks() throws Exception {
        Path a = replica("A");
        String texto = "chave1234";
        Path privateKey = a.resolve("private.key");
        Files.writeString(privateKey, texto, StandardCharsets.UTF_8);
        Path log = gravar("registos.log", registoComTexto(10, "autor", "canal", texto));
        var r = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertTrue(r.conclusiva());
        assertEquals(1, r.ocorrencias().size());
        assertTrue(r.ocorrencias().get(0).ficheiro().endsWith("private.key"));
    }

    @Test
    void zeroKnowledgeMantemCorrespondenciasEntreBlocosELeSoLe() throws Exception {
        Path a = replica("A");
        String texto = "boundary9";
        byte[] prefixo = new byte[8190];
        java.util.Arrays.fill(prefixo, (byte) 0);
        byte[] palavra = texto.getBytes(StandardCharsets.UTF_8);
        byte[] bytes = new byte[prefixo.length + palavra.length];
        System.arraycopy(prefixo, 0, bytes, 0, prefixo.length);
        System.arraycopy(palavra, 0, bytes, prefixo.length, palavra.length);
        Path bin = a.resolve("chunks").resolve("cross-block.bin");
        Files.write(bin, bytes);
        Path log = gravar("registos.log", registoComTexto(9, "autor", "canal", texto));
        byte[] antesBin = Files.readAllBytes(bin);
        byte[] antesLog = Files.readAllBytes(log);

        var r = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertTrue(r.conclusiva());
        assertEquals(1, r.ocorrencias().size());
        assertEquals(8190, r.ocorrencias().get(0).offsetBytes());
        assertArrayEquals(antesBin, Files.readAllBytes(bin));
        assertArrayEquals(antesLog, Files.readAllBytes(log));
    }

    @Test
    void zeroKnowledgeAssinalaFontesEmFaltaComoInconclusivas() throws Exception {
        Path log = gravar("registos.log", registoComTexto(1, "autor", "canal", "texto longo"));
        var r = ArquivoCheck.analisarZeroKnowledge(log, List.of(pasta.resolve("dados-replica-B")));
        assertFalse(r.conclusiva());
        assertTrue(r.ocorrencias().isEmpty());
        assertTrue(ArquivoCheck.relatorioZeroKnowledge(r).contains("INCONCLUSIVA"));
    }

    @Test
    void zeroKnowledgeLogMalformadoAssinalaAnaliseParcial() throws Exception {
        Path a = replica("A");
        Files.write(a.resolve("chunks").resolve("dados.bin"), "abcdefghi".getBytes(StandardCharsets.UTF_8));
        Path log = gravar("registos.log", "linha malformada",
                registoComTexto(1, "autor", "canal", "abcdefghi"));
        var r = ArquivoCheck.analisarZeroKnowledge(log, List.of(a));
        assertFalse(r.conclusiva());
        assertEquals(1, r.ocorrencias().size());
        assertTrue(r.avisos().stream().anyMatch(aviso -> aviso.contains("inválido")));
    }

    @Test
    void integridadeContaEventosPorReplicaEEliminaDuplicadosComprovados() throws Exception {
        String i1 = "1".repeat(64), i2 = "2".repeat(64);
        String t0 = "2026-12-01T10:00:00Z";
        String t1 = "2026-12-01T10:00:01Z";
        String t2 = "2026-12-01T10:00:02Z";
        String i = t0 + ";INTEGRIDADE;" + i1 + ";A";
        String p1 = t0 + ";POSSE_FALHOU;p1;A;" + i2 + ";1;INCORRETA";
        String p2 = t1 + ";POSSE_FALHOU;p2;A;" + i2 + ";2;TIMEOUT";
        gravar("eventos-lider.txt", i, i, t1 + ";INTEGRIDADE;" + i1 + ";A",
                p1, t2 + p1.substring(p1.indexOf(';')), p2,
                t2 + ";POSSE_FALHOU;p3;B;" + i2 + ";3;TIMEOUT");
        var r = ArquivoCheck.analisarIntegridade(pasta);
        var a = r.replicas().get(0);
        var b = r.replicas().get(1);
        assertTrue(r.evidenciaCompleta());
        assertEquals("A", a.replica());
        assertEquals(2, a.eventosIntegridade());
        assertEquals(2, a.eventosPosseFalhou());
        assertEquals(1, a.respostasIncorretas());
        assertEquals(1, a.timeouts());
        assertEquals(Set.of(i1, i2), a.chunksDistintos());
        assertEquals("B", b.replica());
        assertEquals(1, b.eventosPosseFalhou());
        assertEquals(1, b.timeouts());
        assertEquals(Set.of(i2), b.chunksDistintos());
        assertTrue(ArquivoCheck.relatorioIntegridade(r).contains("não provam ausência"));
    }

    @Test
    void integridadeEventosMalformadosDesconhecidosOuAusentesSaoInconclusivos() throws Exception {
        String id = "3".repeat(64);
        gravar("eventos-lider.txt",
                "2026-12-01T10:00:00Z;INTEGRIDADE;inválido;A",
                "2026-12-01T10:00:01Z;POSSE_FALHOU;p3;A;" + id + ";1;OUTRO");
        var malformados = ArquivoCheck.analisarIntegridade(pasta);
        assertFalse(malformados.evidenciaCompleta());
        assertEquals(1, malformados.replicas().get(0).motivosDesconhecidos());
        assertEquals(1, malformados.replicas().get(0).eventosPosseFalhou());

        Files.delete(pasta.resolve("eventos-lider.txt"));
        var ausente = ArquivoCheck.analisarIntegridade(pasta);
        assertFalse(ausente.evidenciaCompleta());
        assertTrue(ausente.replicas().isEmpty());
    }

    @Test
    void integridadeSemEventosNaoDeclaraAusenciaDeFalhas() throws Exception {
        gravar("eventos-lider.txt");
        var r = ArquivoCheck.analisarIntegridade(pasta);
        assertFalse(r.evidenciaCompleta());
        assertTrue(r.avisos().stream().anyMatch(a -> a.contains("zero não prova")));
    }
}
