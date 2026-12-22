package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.Set;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ChunkCatalogTest {

    @TempDir
    Path temporary;

    @Test
    void adicionaReplicaAChunkConhecido() throws Exception {

        ChunkCatalog catalogo = new ChunkCatalog(temporary);

        String chunkId = "a".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        assertTrue(catalogo.adicionarReplica(chunkId, "A"));

        assertEquals(
                Set.of("A"),
                catalogo.get(chunkId).replicas());

        // Confirmar persistencia apos reinicio.
        ChunkCatalog recuperado = new ChunkCatalog(temporary);

        assertEquals(
                Set.of("A"),
                recuperado.get(chunkId).replicas());
    }

    @Test
    void associacaoRepetidaNaoDuplicaNemReescreve()
            throws Exception {

        ChunkCatalog catalogo = new ChunkCatalog(temporary);

        String chunkId = "b".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        assertTrue(catalogo.adicionarReplica(chunkId, "A"));

        Path ficheiro = temporary.resolve("catalogo.txt");

        Files.setLastModifiedTime(
                ficheiro, FileTime.fromMillis(1000000000000L));

        FileTime antes = Files.getLastModifiedTime(ficheiro);

        assertTrue(catalogo.adicionarReplica(chunkId, "A"));

        assertEquals(
                Set.of("A"),
                catalogo.get(chunkId).replicas());

        assertEquals(
                antes,
                Files.getLastModifiedTime(ficheiro));
    }

    @Test
    void chunkDesconhecidoDevolveFalse() throws Exception {

        ChunkCatalog catalogo = new ChunkCatalog(temporary);

        String chunkId = "c".repeat(64);

        assertFalse(
                catalogo.adicionarReplica(chunkId, "A"));

        assertNull(catalogo.get(chunkId));

        assertTrue(catalogo.all().isEmpty());

        assertFalse(
                Files.exists(temporary.resolve("catalogo.txt")));
    }

    // TESTE 1 - ACK ATRIBUI NOVA GERACAO

    @Test
    void ackRenovaGeracaoMesmoComAssociacaoExistente()
            throws Exception {

        ChunkCatalog catalogo =
                new ChunkCatalog(temporary);

        String chunkId = "a".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        assertTrue(catalogo.ack(chunkId, "A", 1));

        long g1 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        // Novo ACK valido da mesma replica.

        assertFalse(catalogo.ack(chunkId, "A", 1));

        long g2 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        assertTrue(g2 > g1);

        assertEquals(
                Set.of("A"),
                catalogo.get(chunkId).replicas());

        assertTrue(catalogo.get(chunkId).durable());
    }


// TESTE 2 - INVENTARIO REPETIDO

    @Test
    void inventarioRepetidoPreservaGeracao()
            throws Exception {

        ChunkCatalog catalogo =
                new ChunkCatalog(temporary);

        String chunkId = "b".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        assertTrue(
                catalogo.adicionarReplica(chunkId, "A"));

        long g1 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        byte[] antes = Files.readAllBytes(
                temporary.resolve("catalogo.txt"));

        assertTrue(
                catalogo.adicionarReplica(chunkId, "A"));

        long g2 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        assertEquals(g1, g2);

        assertArrayEquals(
                antes,
                Files.readAllBytes(
                        temporary.resolve("catalogo.txt")));
    }


// TESTE 3 - GERACAO ANTIGA NAO REMOVE COPIA NOVA

    @Test
    void geracaoAntigaNaoRemoveCopiaReparada()
            throws Exception {

        ChunkCatalog catalogo =
                new ChunkCatalog(temporary);

        String chunkId = "c".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        catalogo.ack(chunkId, "A", 1);

        long g1 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        // Remover a copia antiga.

        assertTrue(
                catalogo.removerReplica(chunkId, "A"));

        assertTrue(
                catalogo.geracaoReplica(chunkId, "A")
                        .isEmpty());

        // Simular reparacao atraves de ACK.

        catalogo.ack(chunkId, "A", 1);

        long g2 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        assertTrue(g2 > g1);

        // Resultado antigo de um desafio.

        assertFalse(
                catalogo.removerReplicaSeGeracao(
                        chunkId, "A", g1));

        assertEquals(
                g2,
                catalogo.geracaoReplica(chunkId, "A")
                        .orElseThrow());

        assertTrue(
                catalogo.get(chunkId).replicas()
                        .contains("A"));

        // Um resultado da geracao atual pode remover.

        assertTrue(
                catalogo.removerReplicaSeGeracao(
                        chunkId, "A", g2));

        assertFalse(
                catalogo.get(chunkId).replicas()
                        .contains("A"));

        // Repetir a remocao nao produz efeito.

        assertFalse(
                catalogo.removerReplicaSeGeracao(
                        chunkId, "A", g2));
    }


// TESTE 4 - CONTADOR SOBREVIVE AO REINICIO

    @Test
    void contadorEGeracoesPersistemAposReinicio()
            throws Exception {

        ChunkCatalog catalogo =
                new ChunkCatalog(temporary);

        String chunkId = "d".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        catalogo.ack(chunkId, "A", 1);

        long g1 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        ChunkCatalog recuperado =
                new ChunkCatalog(temporary);

        assertEquals(
                g1,
                recuperado.geracaoReplica(chunkId, "A")
                        .orElseThrow());

        // Remover a associacao com a maior geracao.

        assertTrue(
                recuperado.removerReplica(chunkId, "A"));

        // Reiniciar novamente sem associacoes existentes.

        ChunkCatalog segundoReinicio =
                new ChunkCatalog(temporary);

        segundoReinicio.ack(chunkId, "A", 1);

        long g2 = segundoReinicio
                .geracaoReplica(chunkId, "A")
                .orElseThrow();

        assertTrue(g2 > g1);
    }


// TESTE 5 - COMPATIBILIDADE COM CATALOGO ANTIGO

    @Test
    void carregaEMigraCatalogoAntigo()
            throws Exception {

        String chunkId = "e".repeat(64);

        Path ficheiro =
                temporary.resolve("catalogo.txt");

        Files.writeString(
                ficheiro,
                chunkId
                        + ";1;10;1024;A,B;DURAVEL\n");

        ChunkCatalog catalogo =
                new ChunkCatalog(temporary);

        assertEquals(
                Set.of("A", "B"),
                catalogo.get(chunkId).replicas());

        assertTrue(catalogo.get(chunkId).durable());

        long gA = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        long gB = catalogo.geracaoReplica(chunkId, "B")
                .orElseThrow();

        assertTrue(gA > 0);
        assertTrue(gB > 0);

        assertNotEquals(gA, gB);

        List<String> linhas =
                Files.readAllLines(ficheiro);

        assertTrue(
                linhas.get(0).startsWith("GERACAO;"));

        ChunkCatalog recuperado =
                new ChunkCatalog(temporary);

        assertEquals(
                gA,
                recuperado.geracaoReplica(chunkId, "A")
                        .orElseThrow());

        assertEquals(
                gB,
                recuperado.geracaoReplica(chunkId, "B")
                        .orElseThrow());
    }


// TESTE 6 - FALHA DE PERSISTENCIA ATOMICA

    @Test
    void falhaAtomicaPreservaCatalogoEGeracoes()
            throws Exception {

        AtomicBoolean falhar =
                new AtomicBoolean(false);

        AtomicReference<Path> temporarioCriado =
                new AtomicReference<>();

        ChunkCatalog catalogo = new ChunkCatalog(
                temporary,
                (origem, destino) -> {

                    if (falhar.get()) {

                        temporarioCriado.set(origem);

                        throw new AtomicMoveNotSupportedException(
                                origem.toString(),
                                destino.toString(),
                                "Falha simulada");
                    }

                    Files.move(
                            origem,
                            destino,
                            StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING);
                });

        String chunkId = "f".repeat(64);

        catalogo.add(chunkId, 1, 10, 1024);

        catalogo.ack(chunkId, "A", 2);

        long g1 = catalogo.geracaoReplica(chunkId, "A")
                .orElseThrow();

        Path ficheiro =
                temporary.resolve("catalogo.txt");

        byte[] antes =
                Files.readAllBytes(ficheiro);

        falhar.set(true);

        // Falha ao renovar uma geracao existente.

        assertThrows(
                IOException.class,
                () -> catalogo.ack(chunkId, "A", 2));

        assertEquals(
                g1,
                catalogo.geracaoReplica(chunkId, "A")
                        .orElseThrow());

        // Falha ao acrescentar uma nova associacao.

        assertThrows(
                IOException.class,
                () -> catalogo.adicionarReplica(chunkId, "B"));

        assertFalse(
                catalogo.get(chunkId).replicas()
                        .contains("B"));

        // Falha ao remover uma associacao.

        assertThrows(
                IOException.class,
                () -> catalogo.removerReplicaSeGeracao(
                        chunkId, "A", g1));

        assertTrue(
                catalogo.get(chunkId).replicas()
                        .contains("A"));

        assertArrayEquals(
                antes,
                Files.readAllBytes(ficheiro));

        assertNotNull(temporarioCriado.get());

        assertFalse(
                Files.exists(temporarioCriado.get()));

        try (var ficheiros = Files.list(temporary)) {

            assertFalse(ficheiros.anyMatch(path ->
                    path.getFileName().toString()
                            .startsWith("catalogo-")
                            && path.getFileName().toString()
                            .endsWith(".tmp")));
        }

        // Confirmar que o contador tambem foi restaurado.

        falhar.set(false);

        catalogo.ack(chunkId, "A", 2);

        assertEquals(
                g1 + 1,
                catalogo.geracaoReplica(chunkId, "A")
                        .orElseThrow());
    }

    @Test
    void manifestoReconstruiCatalogoCompletoEContador() throws Exception {
        ChunkCatalog c = new ChunkCatalog(temporary);
        String a = "a".repeat(64), b = "b".repeat(64);
        c.add(b, 11, 20, 2048);
        c.add(a, 1, 10, 1024);
        c.ack(a, "r2", 1);
        c.ack(a, "r1", 1);
        c.ack(b, "r3", 1);
        long ultima = c.geracaoReplica(b, "r3").orElseThrow();
        c.removerReplica(b, "r3");
        byte[] manifesto = c.paraManifesto();
        Path destino = Files.createDirectory(temporary.resolve("restaurado"));
        ChunkCatalog recuperado = new ChunkCatalog(destino);
        recuperado.deManifesto(manifesto);
        assertArrayEquals(manifesto, recuperado.paraManifesto());
        assertArrayEquals(manifesto, new ChunkCatalog(destino).paraManifesto());
        assertEquals(c.get(a), recuperado.get(a));
        assertEquals(c.get(b), recuperado.get(b));
        assertEquals(c.geracaoReplica(a, "r1"), recuperado.geracaoReplica(a, "r1"));
        recuperado.ack(b, "r4", 1);
        assertTrue(recuperado.geracaoReplica(b, "r4").orElseThrow() > ultima);
    }

    @Test
    void manifestoInvalidoNaoAlteraCatalogoNemFicheiro() throws Exception {
        ChunkCatalog c = new ChunkCatalog(temporary);
        String id = "a".repeat(64);
        c.add(id, 1, 10, 1024);
        c.ack(id, "r1", 1);
        byte[] antes = Files.readAllBytes(temporary.resolve("catalogo.txt"));
        long revisao = c.revisao();
        for (String invalido : List.of(
                "GERACAO;1\n" + id + ";10;1;1024;r1;SELADO;1\n",
                "GERACAO;1\n" + id + ";1;10;1024;r1,r2;SELADO;1,1\n",
                "GERACAO;0\n" + id + ";1;10;1024;r1;SELADO;1\n",
                "GERACAO;1\n" + id + ";1;10;1024;r1;SELADO;1\n" + id + ";1;10;1024;;SELADO;\n")) {
            assertThrows(IOException.class, () -> c.deManifesto(invalido.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            assertArrayEquals(antes, Files.readAllBytes(temporary.resolve("catalogo.txt")));
            assertEquals(revisao, c.revisao());
            assertEquals(Set.of("r1"), c.get(id).replicas());
        }
    }

    @Test
    void revisaoSoAvancaComAlteracaoPersistidaECapturaFicaImutavel() throws Exception {
        AtomicBoolean falhar = new AtomicBoolean(false);
        ChunkCatalog c = new ChunkCatalog(temporary, (origem, destino) -> {
            if (falhar.get()) throw new IOException("falha simulada");
            Files.move(origem, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        });
        String id = "a".repeat(64);
        c.add(id, 1, 10, 1024);
        c.adicionarReplica(id, "r1");
        var captura = c.capturarManifesto();
        byte[] antes = captura.serializar();
        c.adicionarReplica(id, "r1");
        assertEquals(captura.revisao(), c.revisao());
        falhar.set(true);
        assertThrows(IOException.class, () -> c.ack(id, "r1", 1));
        assertEquals(captura.revisao(), c.revisao());
        assertArrayEquals(antes, c.paraManifesto());
        falhar.set(false);
        c.ack(id, "r1", 1);
        assertTrue(c.revisao() > captura.revisao());
        assertArrayEquals(antes, captura.serializar());
        assertFalse(java.util.Arrays.equals(antes, c.paraManifesto()));
    }

    @Test
    void manifestoFalhaPersistenciaPreservaCatalogoAnterior() throws Exception {
        AtomicBoolean falhar = new AtomicBoolean(false);
        ChunkCatalog c = new ChunkCatalog(temporary, (origem, destino) -> {
            if (falhar.get()) throw new IOException("falha simulada");
            Files.move(origem, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        });
        String id = "a".repeat(64);
        c.add(id, 1, 10, 1024);
        byte[] antes = c.paraManifesto();
        byte[] disco = Files.readAllBytes(temporary.resolve("catalogo.txt"));
        long revisao = c.revisao();
        falhar.set(true);
        assertThrows(IOException.class, () -> c.deManifesto("GERACAO;0\n".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        assertArrayEquals(antes, c.paraManifesto());
        assertArrayEquals(disco, Files.readAllBytes(temporary.resolve("catalogo.txt")));
        assertEquals(revisao, c.revisao());
    }
}