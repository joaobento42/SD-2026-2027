package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ReplicaRegistryTest {
    @TempDir
    Path temporary;

    @Test
    void falha1DesativaReservaPendenteApenasQuandoAtivada() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        assertTrue(registry.register("r1", key.getPublic(), registry.newToken(60_000)));
        registry.novaSessao("r1", 1);
        assertTrue(registry.heartbeat("r1", 1, 0, 100, 0, 0, 0));
        Settings settings = new Settings(8765, 2_000, 6_000, 10_000, 600_000,
                3, 2, 4_000, 3, 0, 1.0, 1_000, 30_000);

        try (var propriedades = new PropriedadesFalhaTeste()) {
            assertEquals(List.of("r1"), registry.reserve("a".repeat(64), 60, 1, Set.of(), settings));
            assertTrue(registry.reserve("b".repeat(64), 60, 1, Set.of(), settings).isEmpty());
            registry.release("r1", 60);

            propriedades.ativar(1);
            assertEquals(List.of("r1"), registry.reserve("a".repeat(64), 60, 1, Set.of(), settings));
            assertEquals(List.of("r1"), registry.reserve("b".repeat(64), 60, 1, Set.of(), settings));
            assertEquals(0, registry.snapshot().get(0).reserved);
        }
    }

    @Test
    void tokenIsSingleUseAndSelectionRespectsCapacity() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String token = registry.newToken(60_000);
        assertTrue(registry.register("r1", key.getPublic(), token));
        assertFalse(
                registry.register("r2", KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPublic(), token));
        registry.novaSessao("r1", 1);

        assertTrue(registry.heartbeat(
                "r1", 1, 0, 1_000, 900, 0, 0));
        Settings settings = new Settings(8765, 2_000, 6_000, 10_000, 600_000, 3, 2, 4_000, 3, 100, 1.0, 1_000, 30_000);
        assertTrue(registry.reserve("a".repeat(64), 1, 1, Set.of(), settings).isEmpty(),
                "a margem deve excluir a réplica sem espaço");
    }

    @Test
    void weightedRendezvousFavorsFreeSpaceAndIsDeterministic() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(temporary);
        for (String id : List.of("r8", "r2", "r4", "r6")) {
            KeyPair key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            assertTrue(registry.register(id, key.getPublic(), registry.newToken(60_000)));
        }
        registry.novaSessao("r8", 1);
        registry.novaSessao("r2", 2);
        registry.novaSessao("r4", 3);
        registry.novaSessao("r6", 4);

        assertTrue(registry.heartbeat(
                "r8", 1, 0, 8_000_000, 0, 0, 0));

        assertTrue(registry.heartbeat(
                "r2", 2, 0, 2_000_000, 0, 0, 0));

        assertTrue(registry.heartbeat(
                "r4", 3, 0, 4_000_000, 0, 0, 0));

        assertTrue(registry.heartbeat(
                "r6", 4, 0, 6_000_000, 0, 0, 0));
        Settings settings = new Settings(8765, 2_000, 6_000, 10_000, 600_000, 3, 2, 4_000, 3, 0, 1.0, 1_000, 30_000);

        Map<String, Integer> firstChoices = new java.util.HashMap<>();
        for (int i = 0; i < 5_000; i++) {
            String chunk = String.format("%064x", i);
            List<String> selected = registry.reserve(chunk, 1, 1, Set.of(), settings);
            assertEquals(1, selected.size());
            firstChoices.merge(selected.get(0), 1, Integer::sum);
            registry.release(selected.get(0), 1);
        }
        double r8 = firstChoices.get("r8") / 5_000.0;
        double r2 = firstChoices.get("r2") / 5_000.0;
        assertTrue(r8 > .35 && r8 < .45, "r8=" + r8);
        assertTrue(r2 > .06 && r2 < .14, "r2=" + r2);

        List<String> first = registry.reserve("f".repeat(64), 1, 3, Set.of(), settings);
        for (String id : first)
            registry.release(id, 1);
        List<String> second = registry.reserve("f".repeat(64), 1, 3, Set.of(), settings);
        assertEquals(first, second);
    }

    @Test
    void heartbeatRespeitaSessaoEContador() throws Exception {

        ReplicaRegistry registry = new ReplicaRegistry(temporary);

        KeyPair key = KeyPairGenerator
                .getInstance("Ed25519")
                .generateKeyPair();

        assertTrue(registry.register(
                "r1", key.getPublic(), registry.newToken(60_000)));

        // Primeira sessao
        registry.novaSessao("r1", 1);

        assertTrue(registry.heartbeat(
                "r1", 1, 0, 1000, 100, 1, 1));

        assertTrue(registry.heartbeat(
                "r1", 1, 10, 1000, 100, 1, 1));

        long timestamp = registry.snapshot().get(0).lastHeartbeat;

        // Contador repetido, antigo e negativo
        assertFalse(registry.heartbeat(
                "r1", 1, 10, 1000, 200, 2, 2));

        assertEquals(timestamp,
                registry.snapshot().get(0).lastHeartbeat);

        assertFalse(registry.heartbeat(
                "r1", 1, 9, 1000, 200, 2, 2));

        assertEquals(timestamp,
                registry.snapshot().get(0).lastHeartbeat);

        assertFalse(registry.heartbeat(
                "r1", 1, -1, 1000, 200, 2, 2));

        assertEquals(timestamp,
                registry.snapshot().get(0).lastHeartbeat);

        // Nova sessao: contador reinicializado
        registry.novaSessao("r1", 2);

        assertEquals(-1, registry.snapshot().get(0).hb);

        assertTrue(registry.heartbeat(
                "r1", 2, 0, 1000, 100, 1, 1));

        long novoTimestamp =
                registry.snapshot().get(0).lastHeartbeat;

        // Heartbeat da sessao antiga
        assertFalse(registry.heartbeat(
                "r1", 1, 100, 1000, 200, 2, 2));

        assertEquals(novoTimestamp,
                registry.snapshot().get(0).lastHeartbeat);

        // Confirmar que os dados nao foram alterados
        assertEquals(2, registry.snapshot().get(0).sessionId);
        assertEquals(0, registry.snapshot().get(0).hb);
        assertEquals(100, registry.snapshot().get(0).used);
        assertEquals(1, registry.snapshot().get(0).nChunks);
        assertEquals(1, registry.snapshot().get(0).versaoManifesto);

        // A sessao atual continua operacional
        assertTrue(registry.heartbeat(
                "r1", 2, 1, 1000, 100, 1, 1));
    }

    @Test
    void regressoApenasDepoisDeMorteEUmaVezPorFalha()
            throws Exception {

        ReplicaRegistry registry =
                new ReplicaRegistry(temporary);

        KeyPair key = KeyPairGenerator
                .getInstance("Ed25519")
                .generateKeyPair();

        assertTrue(registry.register(
                "r1",
                key.getPublic(),
                registry.newToken(60_000)));

        Settings settings = Settings.load();

        // PRIMEIRA ENTRADA

        registry.novaSessao("r1", 1);

        assertTrue(registry.heartbeat(
                "r1", 1, 0, 1000, 0, 0, 0));

        assertTrue(registry.aceitarInventario(
                "r1", 1, "ESPONTANEO", System.nanoTime()));

        assertTrue(
                registry.snapshot().get(0).jaEsteveViva);

        assertFalse(registry.consumirRegresso("r1", 1));

        // SIMULAR MORTE

        long ultimoHb =
                registry.snapshot().get(0).lastHeartbeat;

        registry.refreshStates(
                settings,
                ultimoHb + settings.mortaMs() + 1);

        assertEquals(
                ReplicaRegistry.State.MORTA,
                registry.snapshot().get(0).state);

        assertTrue(
                registry.snapshot().get(0).regressoPendente);

        // RECONEXAO

        registry.novaSessao("r1", 2);

        assertTrue(registry.heartbeat(
                "r1", 2, 0, 1000, 0, 0, 0));

        assertEquals(
                ReplicaRegistry.State.VIVA,
                registry.snapshot().get(0).state);

        assertTrue(
                registry.snapshot().get(0).regressoPendente);

        // A sessao anterior nao pode consumir o regresso.

        assertFalse(registry.consumirRegresso("r1", 1));

        // INVENTARIO APOS REGRESSO

        assertTrue(registry.aceitarInventario(
                "r1", 2, "ESPONTANEO", System.nanoTime()));

        assertTrue(registry.consumirRegresso("r1", 2));

        assertFalse(
                registry.snapshot().get(0).regressoPendente);

        // SEGUNDO INVENTARIO VALIDO

        long agora = System.nanoTime();

        registry.prepararInventario(
                "P2",
                Map.of("r1", 2L),
                agora,
                1_000_000_000L);

        assertTrue(registry.aceitarInventario(
                "r1", 2, "P2", agora));

        assertFalse(registry.consumirRegresso("r1", 2));

        // SEGUNDA MORTE

        ultimoHb =
                registry.snapshot().get(0).lastHeartbeat;

        registry.refreshStates(
                settings,
                ultimoHb + settings.mortaMs() + 1);

        assertEquals(
                ReplicaRegistry.State.MORTA,
                registry.snapshot().get(0).state);

        // SEGUNDO REGRESSO

        registry.novaSessao("r1", 3);

        assertTrue(registry.heartbeat(
                "r1", 3, 0, 1000, 0, 0, 0));

        assertTrue(registry.aceitarInventario(
                "r1", 3, "ESPONTANEO", System.nanoTime()));

        assertTrue(registry.consumirRegresso("r1", 3));

        assertFalse(registry.consumirRegresso("r1", 3));

    }

    // METODO AUXILIAR PARA OS TESTES POSSE


    private ReplicaRegistry prepararReplicaPosse()
        throws Exception {

            ReplicaRegistry registry =
                    new ReplicaRegistry(temporary);

            KeyPair keys = KeyPairGenerator
                    .getInstance("Ed25519")
                    .generateKeyPair();

            assertTrue(registry.register(
                    "r1",
                    keys.getPublic(),
                    registry.newToken(60_000)));

            registry.novaSessao("r1", 1);

            assertTrue(registry.heartbeat(
                    "r1", 1, 0, 1000000, 0, 0, 0));

            return registry;
        }


// TESTE 1 - SESSAO ERRADA

        @Test
        void posseRejeitaSessaoErrada()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, hash, 1000, 100));

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 2, hash, 1050)
                    .isEmpty());

            // O pedido valido continua pendente.

            assertTrue(
                    registry.possePendente("P1").isPresent());

            var conclusao = registry.concluirPosse(
                            "P1", "r1", 1, hash, 1050)
                    .orElseThrow();

            assertEquals(
                    ReplicaRegistry.ResultadoPosse.CORRETA,
                    conclusao.resultado());
        }


// TESTE 2 - PEDIDO EXPIRADO

        @Test
        void posseExpiradaApenasConcluiPorTimeout()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, hash, 1000, 100));

            // Ainda nao expirou.

            assertTrue(
                    registry.expirarPosse("P1", 1099)
                            .isEmpty());

            // Resposta exatamente no limite: expirada.

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 1, hash, 1100)
                    .isEmpty());

            var conclusao = registry.expirarPosse(
                    "P1", 1100).orElseThrow();

            assertEquals(
                    ReplicaRegistry.ResultadoPosse.TIMEOUT,
                    conclusao.resultado());

            assertTrue(
                    registry.possePendente("P1").isEmpty());

            // Timeout repetido sem efeito.

            assertTrue(
                    registry.expirarPosse("P1", 1200)
                            .isEmpty());

            // Resposta tardia sem efeito.

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 1, hash, 1200)
                    .isEmpty());
        }


// TESTE 3 - RESPOSTA DUPLICADA

        @Test
        void posseDuplicadaNaoConcluiDuasVezes()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, hash, 1000, 100));

            var conclusao = registry.concluirPosse(
                            "P1", "r1", 1, hash, 1050)
                    .orElseThrow();

            assertEquals(
                    ReplicaRegistry.ResultadoPosse.CORRETA,
                    conclusao.resultado());

            assertEquals(
                    chunkId,
                    conclusao.pendente().chunkId());

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 1, hash, 1051)
                    .isEmpty());

            assertTrue(
                    registry.expirarPosse("P1", 1200)
                            .isEmpty());
        }


// TESTE 4 - HASH INCORRETO

        @Test
        void posseComHashErradoConcluiUmaVez()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String esperado = "b".repeat(64);
            String errado = "c".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, esperado, 1000, 100));

            var conclusao = registry.concluirPosse(
                            "P1", "r1", 1, errado, 1050)
                    .orElseThrow();

            assertEquals(
                    ReplicaRegistry.ResultadoPosse.INCORRETA,
                    conclusao.resultado());

            assertTrue(
                    registry.possePendente("P1").isEmpty());

            // Uma resposta correta posterior nao altera o resultado.

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 1, esperado, 1051)
                    .isEmpty());

            assertTrue(
                    registry.expirarPosse("P1", 1200)
                            .isEmpty());
        }


// TESTE 5 - CORRIDA ENTRE RESPOSTA E TIMEOUT

        @Test
        void respostaETimeoutNaoConcluemSimultaneamente()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            ExecutorService executor =
                    Executors.newFixedThreadPool(2);

            try {

                // Repetir a corrida 100 vezes.

                for (int i = 0; i < 100; i++) {

                    String pedido = "P" + i;

                    assertTrue(registry.registarPosse(
                            pedido, "r1", 1,
                            chunkId, hash, 1000, 100));

                    CountDownLatch prontas =
                            new CountDownLatch(2);

                    CountDownLatch inicio =
                            new CountDownLatch(1);

                    var resposta = executor.submit(() -> {

                        prontas.countDown();
                        inicio.await();

                        return registry.concluirPosse(
                                pedido, "r1", 1, hash, 1099);
                    });

                    var timeout = executor.submit(() -> {

                        prontas.countDown();
                        inicio.await();

                        return registry.expirarPosse(
                                pedido, 1100);
                    });

                    assertTrue(prontas.await(
                            3, TimeUnit.SECONDS));

                    inicio.countDown();

                    var resultadoResposta =
                            resposta.get(3, TimeUnit.SECONDS);

                    var resultadoTimeout =
                            timeout.get(3, TimeUnit.SECONDS);

                    int conclusoes =
                            (resultadoResposta.isPresent() ? 1 : 0)
                                    + (resultadoTimeout.isPresent() ? 1 : 0);

                    // Apenas um concorrente conclui o pedido.

                    assertEquals(1, conclusoes);

                    assertTrue(
                            registry.possePendente(pedido)
                                    .isEmpty());
                }

            } finally {

                executor.shutdownNow();
            }
        }


// TESTE 6 - SESSAO SUBSTITUIDA

        @Test
        void novaSessaoInvalidaPedidosPosseAnteriores()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, hash, 1000, 100));

            registry.novaSessao("r1", 2);

            assertTrue(
                    registry.possePendente("P1").isEmpty());

            assertTrue(registry.concluirPosse(
                            "P1", "r1", 1, hash, 1050)
                    .isEmpty());

            assertTrue(
                    registry.expirarPosse("P1", 1200)
                            .isEmpty());

            // A nova sessao pode receber novos desafios.

            assertTrue(registry.registarPosse(
                    "P2", "r1", 2,
                    chunkId, hash, 1000, 100));

            assertTrue(registry.concluirPosse(
                            "P2", "r1", 2, hash, 1050)
                    .isPresent());
        }


// TESTE 7 - CANCELAMENTO ISOLADO

        @Test
        void cancelarPosseNaoAfetaOutrosPedidos()
        throws Exception {

            ReplicaRegistry registry =
                    prepararReplicaPosse();

            String chunkId = "a".repeat(64);
            String hash = "b".repeat(64);

            assertTrue(registry.registarPosse(
                    "P1", "r1", 1,
                    chunkId, hash, 1000, 100));

            assertTrue(registry.registarPosse(
                    "P2", "r1", 1,
                    chunkId, hash, 1000, 100));

            var primeiro =
                    registry.possePendente("P1")
                            .orElseThrow();

            assertTrue(
                    registry.cancelarPosse("P1", primeiro));

            assertTrue(
                    registry.possePendente("P1").isEmpty());

            assertTrue(
                    registry.possePendente("P2").isPresent());

            assertTrue(registry.concluirPosse(
                            "P2", "r1", 1, hash, 1050)
                    .isPresent());
        }
    }
