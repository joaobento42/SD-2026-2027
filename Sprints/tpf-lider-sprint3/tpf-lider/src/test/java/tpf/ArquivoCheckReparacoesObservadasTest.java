package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ArquivoCheckReparacoesObservadasTest {
    @TempDir Path lider;
    private static final String CHUNK = "a".repeat(64);
    private static final String OUTRO = "b".repeat(64);

    private static String evento(int segundo, String detalhe) {
        return String.format(java.util.Locale.ROOT, "2026-01-01T00:00:%02dZ;%s\n", segundo, detalhe);
    }

    private static String inicio() {
        return evento(10, "REPARACAO_INICIO;p1;" + CHUNK);
    }

    private static String storeAck(String destino, int segundo) {
        return evento(segundo, "REPARACAO_STORE;p1;" + CHUNK + ";r2;" + destino)
                + evento(segundo + 1, "REPARACAO_ACK;p1;" + CHUNK + ";" + destino)
                + evento(segundo + 1, "REPARACAO;" + CHUNK + ";r2;" + destino);
    }

    private static String fim(int segundo, String resultado) {
        return evento(segundo, "REPARACAO_FIM;p1;" + CHUNK + ";" + resultado);
    }

    private String relatorio(String eventos) throws Exception {
        Path log = Files.writeString(lider.resolve("eventos-lider.txt"), eventos);
        var r = ArquivoCheck.analisarReparacoes(lider, null);
        assertFalse(r.conclusiva()); // sem falhas.txt não há atribuição por falha
        String saida = ArquivoCheck.relatorioReparacoes(r);
        assertEquals(eventos, Files.readString(log));
        assertTrue(saida.contains("falhas.txt não fornecido"));
        return saida;
    }

    private static void semSucesso(String s) {
        assertTrue(s.contains("estado INCONCLUSIVO"));
        assertTrue(s.contains("Ciclos completos confirmados: 0"));
        assertTrue(s.contains("Chunks distintos com ACK em ciclos válidos observados: 0"));
    }

    @Test void cicloValidoMostraMortaDestinosDuracaoEContaChunkUmaVez() throws Exception {
        String s = relatorio(evento(1, "ESTADO;ESTADO r9 VIVA -> MORTA")
                + evento(1, "REPLICA_MORTA;r9;" + CHUNK)
                + inicio() + storeAck("r1", 11) + storeAck("r3", 13)
                + fim(20, "COMPLETA"));
        assertTrue(s.contains("MORTA observada | réplica r9 | instante 2026-01-01T00:00:01Z"));
        assertTrue(s.contains("duração do ciclo 10000 ms"));
        assertTrue(s.contains("último ACK correlacionado 2026-01-01T00:00:14Z"));
        assertTrue(s.contains("origem r2 | destino r1"));
        assertTrue(s.contains("origem r2 | destino r3"));
        assertTrue(s.contains("Ciclos completos confirmados: 1"));
        assertTrue(s.contains("Chunks distintos com ACK em ciclos válidos observados: 1"));
    }

    @Test void fimAusentePreservaStoreAckSemConfirmarReparacao() throws Exception {
        String s = relatorio(inicio() + storeAck("r1", 11));
        assertTrue(s.contains("Ciclo observado p1"));
        assertTrue(s.contains("fim indisponível | duração do ciclo indisponível"));
        assertTrue(s.contains("| STORE | chunk " + CHUNK + " | origem r2 | destino r1"));
        assertTrue(s.contains("| ACK | chunk " + CHUNK + " | destino r1"));
        semSucesso(s);
    }

    @Test void fimAnteriorAoInicioNaoProduzDuracaoNegativa() throws Exception {
        String s = relatorio(inicio() + storeAck("r1", 11) + fim(9, "COMPLETA"));
        assertTrue(s.contains("fim 2026-01-01T00:00:09Z | duração do ciclo indisponível"));
        assertTrue(s.contains("| ACK | chunk " + CHUNK + " | destino r1"));
        semSucesso(s);
    }

    @Test void ackSemStoreEDuplicadoSaoVisiveisMasNaoConfirmamCiclo() throws Exception {
        String s = relatorio(inicio() + storeAck("r1", 11)
                + evento(13, "REPARACAO_ACK;p1;" + CHUNK + ";r1")
                + evento(14, "REPARACAO_ACK;p1;" + CHUNK + ";r8") + fim(20, "COMPLETA"));
        assertTrue(s.contains("ACK observados 3 | ACK correlacionados 1"));
        assertTrue(s.contains("2026-01-01T00:00:13Z | ACK | chunk " + CHUNK + " | destino r1"));
        assertTrue(s.contains("2026-01-01T00:00:14Z | ACK | chunk " + CHUNK + " | destino r8"));
        semSucesso(s);
    }

    @Test void ackDeOutroChunkPermaneceObservavelEInvalidaCiclo() throws Exception {
        String s = relatorio(inicio() + storeAck("r1", 11)
                + evento(13, "REPARACAO_ACK;p1;" + OUTRO + ";r1") + fim(20, "COMPLETA"));
        assertTrue(s.contains("| ACK | chunk " + OUTRO + " | destino r1"));
        assertTrue(s.contains("chunk contraditório"));
        semSucesso(s);
    }

    @Test void eventoSemInicioETemporalmenteInvalidoNaoContaComoSucesso() throws Exception {
        String s = relatorio(evento(5, "REPARACAO_ACK;orfao;" + CHUNK + ";r8")
                + inicio() + storeAck("r1", 11) + fim(20, "COMPLETA")
                + evento(21, "REPARACAO_ACK;p1;" + CHUNK + ";r1"));
        assertTrue(s.contains("Evidência INCONCLUSIVA sem início correspondente: orfao"));
        assertTrue(s.contains("| ACK | chunk " + CHUNK + " | destino r8"));
        assertTrue(s.contains("2026-01-01T00:00:21Z | ACK | chunk " + CHUNK + " | destino r1"));
        semSucesso(s);
    }

    @Test void cicloInvalidoNaoAnulaCicloValidoIndependente() throws Exception {
        String valido = (inicio() + storeAck("r3", 11) + fim(20, "COMPLETA"))
                .replace(";p1;", ";p2;").replace(CHUNK, OUTRO);
        String s = relatorio(inicio() + storeAck("r1", 11) + valido);
        assertTrue(s.contains("Ciclos de reparação observados: 2"));
        assertTrue(s.contains("Ciclo observado p1"));
        assertTrue(s.contains("Ciclo observado p2"));
        assertTrue(s.contains("estado INCONCLUSIVO"));
        assertTrue(s.contains("estado VÁLIDO"));
        assertTrue(s.contains("Ciclos completos confirmados: 1"));
        assertTrue(s.contains("Chunks distintos com ACK em ciclos válidos observados: 1"));
    }

}
