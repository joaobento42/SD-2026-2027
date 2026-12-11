package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_OUT)
@ResourceLock(Resources.SYSTEM_ERR)
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ArquivoCheckCliCompletaTest {
    @TempDir Path pasta;
    private static final String[] TITULOS = {
            "=== 1. DURABILIDADE ===", "=== 2. REPLICAÇÃO FINAL ===",
            "=== 3. OCUPAÇÃO ===", "=== 4. REPARAÇÕES ===",
            "=== 5. ZERO-KNOWLEDGE ===", "=== 6. INTEGRIDADE ==="};
    private static final String CHUNK = "a".repeat(64);
    private record Dados(Path lider, Path replica) { }

    private Dados preparar() throws Exception {
        Path lider = Files.createDirectories(pasta.resolve("lider"));
        Path replica = Files.createDirectories(pasta.resolve("dados-replica-r1"));
        Files.createDirectory(replica.resolve("chunks"));
        Files.writeString(replica.resolve("quota-bytes.txt"), "1000\n");
        String linha = "1;1234;autor;canal;" + Base64.getEncoder().encodeToString(
                "texto-secreto".getBytes(StandardCharsets.UTF_8)) + "\n";
        Files.writeString(lider.resolve("registos-referencia.log"), linha);
        Files.writeString(lider.resolve("registos.log"), linha);
        Files.writeString(lider.resolve("eventos-referencia.txt"), "");
        Files.writeString(lider.resolve("catalogo.txt"), "GERACAO;0\n");
        Files.writeString(lider.resolve("eventos-lider.txt"),
                "2026-01-01T00:00:00Z;INTEGRIDADE;" + CHUNK + ";r1\n");
        return new Dados(lider, replica);
    }

    private static String executar(Dados d, String r, String completos, Path falhas) {
        String oldR = System.getProperty("tpf.r");
        String oldC = System.getProperty("tpf.arquivocheck.eventos-completos");
        PrintStream stdout = System.out;
        PrintStream stderr = System.err;
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        try (var captOut = new PrintStream(out, true, StandardCharsets.UTF_8);
             var captErr = new PrintStream(err, true, StandardCharsets.UTF_8)) {
            definir("tpf.r", r);
            definir("tpf.arquivocheck.eventos-completos", completos);
            System.setOut(captOut);
            System.setErr(captErr);
            ArquivoCheck.main(falhas == null
                    ? new String[]{d.lider().toString(), d.replica().toString()}
                    : new String[]{d.lider().toString(), d.replica().toString(), falhas.toString()});
        } finally {
            System.setOut(stdout);
            System.setErr(stderr);
            definir("tpf.r", oldR);
            definir("tpf.arquivocheck.eventos-completos", oldC);
        }
        assertEquals("", err.toString(StandardCharsets.UTF_8));
        String saida = out.toString(StandardCharsets.UTF_8);
        int anterior = -1;
        for (String titulo : TITULOS) {
            int pos = saida.indexOf(titulo);
            assertTrue(pos > anterior, titulo);
            assertEquals(pos, saida.lastIndexOf(titulo));
            anterior = pos;
        }
        return saida;
    }

    private static void definir(String chave, String valor) {
        if (valor == null) System.clearProperty(chave);
        else System.setProperty(chave, valor);
    }

    private static String sec(String saida, int i) {
        int inicio = saida.indexOf(TITULOS[i - 1]);
        int fim = i == 6 ? saida.length() : saida.indexOf(TITULOS[i]);
        return saida.substring(inicio, fim);
    }

    @Test void seisSecoesUsamEvidenciasEPropriedadesCorretas() throws Exception {
        Dados d = preparar();
        Files.writeString(d.lider().resolve("registos.log"), "");
        Path falhas = Files.writeString(pasta.resolve("falhas.txt"), "");
        String s = executar(d, "4", "true", falhas);
        assertTrue(sec(s, 1).contains("NUNCA_SELADO: 1"));
        assertTrue(sec(s, 2).contains("R: 4"));
        assertTrue(sec(s, 3).contains("0/1000"));
        assertTrue(sec(s, 4).contains("CONCLUSIVA"));
        assertTrue(sec(s, 5).contains("Sequências distintas pesquisadas (9 code points): 5"));
        assertTrue(sec(s, 6).contains("r1 | 1 |"));
        assertEquals("", Files.readString(d.lider().resolve("registos.log")));
        assertEquals("GERACAO;0\n", Files.readString(d.lider().resolve("catalogo.txt")));
    }

    @Test void ausenciaReferenciaNaoImpedeOutrasSecoes() throws Exception {
        Dados d = preparar();
        Files.delete(d.lider().resolve("registos-referencia.log"));
        String s = executar(d, "3", null, null);
        assertTrue(sec(s, 1).contains("INCONCLUSIVA"));
        assertTrue(sec(s, 5).contains("INCONCLUSIVA"));
        assertTrue(sec(s, 2).contains("R: 3"));
        assertTrue(sec(s, 6).contains("r1 | 1 |"));
        assertFalse(Files.exists(d.lider().resolve("registos-referencia.log")));
    }

    @Test void catalogoMalformadoNaoImpedeOutrasSecoes() throws Exception {
        Dados d = preparar();
        Path cat = Files.writeString(d.lider().resolve("catalogo.txt"), "invalido\n");
        String s = executar(d, "3", "true", null);
        assertTrue(sec(s, 2).contains("Análise: INCONCLUSIVA"));
        assertTrue(sec(s, 2).contains("Catálogo inválido"));
        assertTrue(sec(s, 3).contains("0/1000"));
        assertTrue(sec(s, 6).contains("r1 | 1 |"));
        assertEquals("invalido\n", Files.readString(cat));
    }

    @Test void faltaFalhasMantemCiclosObservadosSemAtribuirCausalidade() throws Exception {
        Dados d = preparar();
        Files.writeString(d.lider().resolve("eventos-lider.txt"),
                "2026-01-01T00:00:01Z;REPARACAO_INICIO;p1;" + CHUNK + "\n"
                + "2026-01-01T00:00:02Z;REPARACAO_STORE;p1;" + CHUNK + ";r2;r1\n"
                + "2026-01-01T00:00:03Z;REPARACAO_ACK;p1;" + CHUNK + ";r1\n"
                + "2026-01-01T00:00:03Z;REPARACAO;" + CHUNK + ";r2;r1\n"
                + "2026-01-01T00:00:04Z;REPARACAO_FIM;p1;" + CHUNK + ";COMPLETA\n");
        String s = sec(executar(d, "3", null, null), 4);
        assertTrue(s.contains("INCONCLUSIVA"));
        assertTrue(s.contains("falhas.txt não fornecido"));
        assertTrue(s.contains("Ciclo observado p1"));
        assertTrue(s.contains("Chunks distintos com ACK em ciclos válidos observados: 1"));
        assertTrue(s.contains("atribuição/duração por falha: indisponível"));
    }

    @Test void rDesconhecidoOuInvalidoNaoInventadoECompletudePorDefeitoFalsa() throws Exception {
        Dados d = preparar();
        Files.writeString(d.lider().resolve("registos.log"), "");
        for (String r : new String[]{null, "abc", "0"}) {
            String s = executar(d, r, null, null);
            assertTrue(sec(s, 2).contains("Análise: INCONCLUSIVA"));
            assertTrue(sec(s, 1).contains("INCONCLUSIVO: 1"));
            assertTrue(sec(s, 6).contains("r1 | 1 |"));
        }
    }
}
