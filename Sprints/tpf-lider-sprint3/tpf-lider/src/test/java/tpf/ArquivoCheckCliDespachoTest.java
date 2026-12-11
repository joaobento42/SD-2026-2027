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
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_OUT)
@ResourceLock(Resources.SYSTEM_ERR)
class ArquivoCheckCliDespachoTest {
    @TempDir Path pasta;

    private record Saida(String stdout, String stderr) { }

    private static Saida executar(String... args) {
        PrintStream stdout = System.out;
        PrintStream stderr = System.err;
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        try (var capturaOut = new PrintStream(out, true, StandardCharsets.UTF_8);
             var capturaErr = new PrintStream(err, true, StandardCharsets.UTF_8)) {
            System.setOut(capturaOut);
            System.setErr(capturaErr);
            ArquivoCheck.main(args);
        } finally {
            System.setOut(stdout);
            System.setErr(stderr);
        }
        return new Saida(out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    @Test
    void cliDurabilidadeMantemModoIsoladoECompletudeOpcional() throws Exception {
        Path ref = Files.writeString(pasta.resolve("ref.log"),
                "1;1234;autor;canal;cmVnaXN0bw==\n");
        Path fim = Files.writeString(pasta.resolve("final.log"), "");
        Path eventos = Files.writeString(pasta.resolve("eventos.txt"), "");
        Saida parcial = executar("--durabilidade", ref.toString(), fim.toString(), eventos.toString());
        assertEquals("", parcial.stderr());
        assertEquals(ArquivoCheck.relatorioDurabilidade(
                ArquivoCheck.analisarDurabilidade(ref, fim, eventos, false)), parcial.stdout());
        assertTrue(parcial.stdout().contains("INCONCLUSIVO: 1"));
        assertFalse(parcial.stdout().contains("=== 2."));

        Saida completa = executar("--durabilidade", ref.toString(), fim.toString(),
                eventos.toString(), "--eventos-completos");
        assertEquals("", completa.stderr());
        assertEquals(ArquivoCheck.relatorioDurabilidade(
                ArquivoCheck.analisarDurabilidade(ref, fim, eventos, true)), completa.stdout());
        assertTrue(completa.stdout().contains("NUNCA_SELADO: 1"));
        assertFalse(completa.stdout().contains("=== 2."));
    }

    @Test
    void cliReplicacaoMantemModoIsoladoEFatorRPosicional() throws Exception {
        byte[] dados = {1, 2, 3, 4};
        String id = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        Path catalogo = Files.writeString(pasta.resolve("catalogo.txt"),
                "GERACAO;1\n" + id + ";1;1;4;r1;DURAVEL;1\n");
        Path replica = pasta.resolve("dados-replica-r1");
        Path chunks = Files.createDirectories(replica.resolve("chunks"));
        Files.write(chunks.resolve(id + ".bin"), dados);
        Files.writeString(chunks.resolve(id + ".hdr"), "cabecalho");
        Saida saida = executar("--replicacao", catalogo.toString(), "2", replica.toString());
        assertEquals("", saida.stderr());
        assertEquals(ArquivoCheck.relatorioReplicacao(
                ArquivoCheck.analisarReplicacao(catalogo, List.of(replica), 2)), saida.stdout());
        assertTrue(saida.stdout().contains("R: 2\n"));
        assertTrue(saida.stdout().contains("Catalogadas: 1 / 0 / 0"));
        assertTrue(saida.stdout().contains("Hash válido + .hdr observado: 1 / 0 / 0"));
        assertFalse(saida.stdout().contains("=== 1."));
        assertFalse(saida.stdout().contains("=== 3."));
    }

    @Test
    void cliModosAntigosComArgumentosInvalidosMantemMensagensDeUso() {
        Saida d = executar("--durabilidade");
        assertEquals("", d.stdout());
        assertTrue(d.stderr().contains("Uso: ArquivoCheck --durabilidade"));
        Saida r = executar("--replicacao");
        assertEquals("", r.stdout());
        assertTrue(r.stderr().contains("Uso: ArquivoCheck --replicacao"));
    }

    @Test
    void modoCompletoSemFalhasPreservaTodasAsReplicas() {
        Path lider = pasta.resolve("lider com espacos");
        Path a = pasta.resolve("dados-replica-A");
        Path b = pasta.resolve("dados-replica-B");
        var cli = ArquivoCheck.interpretarCliCompleta(new String[]{
                lider.toString(), a.toString(), b.toString()});
        assertEquals(lider, cli.lider());
        assertEquals(List.of(a, b), cli.replicas());
        assertNull(cli.falhas());
        assertFalse(Files.exists(lider));
        assertFalse(Files.exists(a));
    }

    @Test
    void falhasOpcionalIdentificadaPeloUltimoNomeMesmoAusente() {
        Path lider = pasta.resolve("lider");
        Path a = pasta.resolve("dados-replica-A");
        Path falhas = pasta.resolve("evidencias").resolve("falhas.txt");
        var cli = ArquivoCheck.interpretarCliCompleta(new String[]{
                lider.toString(), a.toString(), falhas.toString()});
        assertEquals(List.of(a), cli.replicas());
        assertEquals(falhas, cli.falhas());
        assertFalse(Files.exists(falhas));
        assertThrows(UnsupportedOperationException.class, () -> cli.replicas().add(falhas));
    }

    @Test
    void modoCompletoRejeitaArgumentosInvalidos() {
        for (String[] args : List.of(new String[0], new String[]{"lider"},
                new String[]{"lider", "falhas.txt"},
                new String[]{"lider", "falhas.txt", "replica"},
                new String[]{"lider", "replica", "--opcao"},
                new String[]{"lider", " "})) {
            assertThrows(IllegalArgumentException.class,
                    () -> ArquivoCheck.interpretarCliCompleta(args));
        }
    }

    @Test
    void modoCompletoDespachaRelatorioMesmoSemEvidenciasENaoCriaFicheiros() {
        Path lider = pasta.resolve("lider");
        Path replica = pasta.resolve("dados-replica-A");
        Saida saida = executar(lider.toString(), replica.toString());
        assertEquals("", saida.stderr());
        for (int i = 1; i <= 6; i++) {
            assertTrue(saida.stdout().contains("=== " + i + "."));
        }
        assertTrue(saida.stdout().contains("INCONCLUSIVA"));
        assertFalse(saida.stdout().contains("ainda não integrado"));
        assertFalse(Files.exists(lider));
        assertFalse(Files.exists(replica));
    }

    @Test
    void modoCompletoInvalidoApresentaUsoSemExecutarAnalises() {
        for (String[] args : List.of(new String[0], new String[]{"lider"},
                new String[]{"--desconhecido", "replica"},
                new String[]{"lider", "falhas.txt"})) {
            Saida saida = executar(args);
            assertEquals("", saida.stdout());
            assertTrue(saida.stderr().contains("Uso: ArquivoCheck <pastaLider>"));
            assertFalse(saida.stderr().contains("Modo completo reconhecido"));
        }
    }
}
