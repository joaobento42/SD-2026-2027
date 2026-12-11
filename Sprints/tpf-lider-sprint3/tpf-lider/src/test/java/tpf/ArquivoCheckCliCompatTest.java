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
class ArquivoCheckCliCompatTest {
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
}
