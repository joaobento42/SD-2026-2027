package tpf;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class DiscordRespostasTest {
    private static Registo registo(long lsn, String texto) {
        return new Registo(lsn, 123, "autor", "arquivo", texto);
    }

    @Test
    void completaMesmoComFalhaDeIntegridadeUltrapassada() {
        var r = DiscordRespostas.recuperacao(11, 12, new Recovery.Resultado(
                List.of(registo(12, "segundo"), registo(11, "primeiro")), List.of(),
                List.of("r2"), List.of("chunk;r1")));
        assertTrue(r.texto().startsWith("RECUPERACAO COMPLETA"));
        assertTrue(r.texto().contains("Replicas utilizadas: r2"));
        assertTrue(r.texto().contains("Falhas de integridade: chunk;r1"));
        assertTrue(r.texto().contains("LSN em falta: nenhum"));
        assertTrue(r.texto().indexOf("primeiro") < r.texto().indexOf("segundo"));
        assertNull(r.anexo());
    }

    @Test
    void incompletaPreservaRegistosELacunas() {
        var r = DiscordRespostas.recuperacao(11, 14, new Recovery.Resultado(
                List.of(registo(12, "disponivel")), List.of(new Recovery.Intervalo(11, 11),
                new Recovery.Intervalo(13, 14)), List.of("r2"), List.of("chunk;r1")));
        assertTrue(r.texto().startsWith("RECUPERACAO INCOMPLETA"));
        assertTrue(r.texto().contains("disponivel"));
        assertTrue(r.texto().contains("LSN em falta: 11, 13–14"));
        assertTrue(r.texto().contains("chunk;r1"));
    }

    @Test
    void semRegistosMantemInformacaoDisponivel() {
        var r = DiscordRespostas.recuperacao(11, 14, new Recovery.Resultado(
                List.of(), List.of(new Recovery.Intervalo(11, 14)), List.of(), List.of("chunk;r1")));
        assertTrue(r.texto().startsWith("RECUPERACAO SEM REGISTOS"));
        assertTrue(r.texto().contains("LSN em falta: 11–14"));
        assertTrue(r.texto().contains("Falhas de integridade: chunk;r1"));
    }

    @Test
    void excecaoOperacionalNaoFabricaResultado() {
        var r = DiscordRespostas.executar(11, 14, (de, ate) -> { throw new IOException("falha"); });
        assertTrue(r.texto().startsWith("ERRO:"));
        assertFalse(r.texto().contains("Registos:"));
        assertFalse(r.texto().contains("LSN em falta:"));
        assertNull(r.anexo());
    }

    @Test
    void resultadoLongoUsaAnexoUtf8SemTruncar() {
        String texto = "áç🙂".repeat(900);
        var r = DiscordRespostas.recuperacao(11, 12, new Recovery.Resultado(
                List.of(registo(11, texto)), List.of(new Recovery.Intervalo(12, 12)),
                List.of("r2"), List.of("chunk;r1")));
        assertEquals("recuperacao.txt", r.nomeAnexo());
        assertTrue(r.texto().length() <= 2000);
        String integral = new String(r.anexo(), StandardCharsets.UTF_8);
        assertTrue(integral.contains(texto));
        assertTrue(integral.contains("LSN em falta: 12"));
        assertTrue(integral.contains("chunk;r1"));
    }

    @Test
    void interrupcaoRestauraFlagSemFabricarResultado() {
        try {
            var r = DiscordRespostas.executar(11, 11, (de, ate) -> { throw new InterruptedException(); });
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(r.texto().startsWith("ERRO:"));
            assertFalse(r.texto().contains("Registos:"));
        } finally { Thread.interrupted(); }
    }

    @Test
    void intervaloInvalidoNaoInvocaRecuperacao() {
        var r = DiscordRespostas.executar(0, 1, (de, ate) -> {
            fail("Nao deve chamar a recuperacao"); return null;
        });
        assertTrue(r.texto().startsWith("ERRO:"));
    }
}
