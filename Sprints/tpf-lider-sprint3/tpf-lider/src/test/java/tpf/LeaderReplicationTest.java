package tpf;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicReference;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class LeaderReplicationTest {

    @TempDir
    Path temporary;


    // CONSTRUTORES: observar o agendamento, sem esperar por uma ronda.
    @Test
    void construtorPublicoPadraoAgendaUmaVez() throws Exception {
        String antigaPorta = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot leader = new LeaderBot(temporary)) {
            assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertTrue(leader.reconciliadorIniciado());
            assertEquals(1, leader.agendamentosReconciliador());
        } finally {
            restore("tpf.porto", antigaPorta);
        }
    }

    @Test
    void construtorPublicoParametrizadoAgendaUmaVez() throws Exception {
        String antigaPorta = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot leader = new LeaderBot(temporary, 1, 64, 60_000)) {
            assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertTrue(leader.reconciliadorIniciado());
            assertEquals(1, leader.agendamentosReconciliador());
        } finally {
            restore("tpf.porto", antigaPorta);
        }
    }

    @Test
    void construtorInternoMantemReconciliadorParado() throws Exception {
        String antigaPorta = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot leader = new LeaderBot(temporary, 1, 64, 60_000, false)) {
            assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertFalse(leader.reconciliadorIniciado());
            assertEquals(0, leader.agendamentosReconciliador());
        } finally {
            restore("tpf.porto", antigaPorta);
        }
    }

    @Test
    void iniciarReconciliadorDuasVezesNaoDuplicaAgendamento() throws Exception {
        String antigaPorta = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot leader = new LeaderBot(temporary, 1, 64, 60_000, false)) {
            assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertEquals(0, leader.agendamentosReconciliador());
            leader.iniciarReconciliador();
            leader.iniciarReconciliador();
            assertTrue(leader.reconciliadorIniciado());
            assertEquals(1, leader.agendamentosReconciliador());
            leader.pararReconciliador();
            assertFalse(leader.reconciliadorIniciado());
            assertEquals(1, leader.agendamentosReconciliador());
        } finally {
            restore("tpf.porto", antigaPorta);
        }
    }

    // RECUPERACAO TOTAL: primeira etapa, arranque fechado a escritas.
    @Test
    void instalacaoNovaSemChunksReiniciaEmModoNormal() throws Exception {
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try {
            try (LeaderBot leader = new LeaderBot(temporary)) {
                assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertFalse(leader.emRecuperacao());
                assertTrue(Files.exists(temporary.resolve("catalogo.txt")));
                assertTrue(leader.catalogoAtual().isEmpty());
            }
            try (LeaderBot leader = new LeaderBot(temporary)) {
                assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertFalse(leader.emRecuperacao());
                assertEquals(1, leader.agendamentosReconciliador());
            }
        } finally { restore("tpf.porto", portaAnterior); }
    }

    @Test
    void arranqueComChaveSemCatalogoBloqueiaEscritasEReconciliador() throws Exception {
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try {
            ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key"));
            Files.writeString(temporary.resolve("replicas.txt"), "");
            try (LeaderBot leader = new LeaderBot(temporary)) {
                assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertTrue(leader.emRecuperacao());
                assertFalse(leader.reconciliadorIniciado());
                leader.iniciarReconciliador();
                assertEquals(0, leader.agendamentosReconciliador());
                assertFalse(leader.rondaReconciliacao());
                assertEquals(0, leader.repararRonda(2));
                assertEquals(0, leader.removerExcedentesRonda());
                assertTrue(leader.publicarManifesto().isEmpty());
                assertThrows(IOException.class, () -> leader.registar("a", "arquivo", "nao escrever"));
                assertThrows(IOException.class, () -> leader.recuperar(1, 1));
                assertThrows(IOException.class, () -> leader.recuperarDetalhado(1, 1));
                assertFalse(Files.exists(temporary.resolve("registos.log")));
                assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
                assertFalse(Files.exists(temporary.resolve("manifesto-versao.txt")));
                assertTrue(Files.readAllLines(temporary.resolve("eventos-lider.txt")).stream()
                        .anyMatch(l -> l.contains(";RECUPERACAO_PENDENTE;")));
            }
        } finally { restore("tpf.porto", portaAnterior); }
    }

    @Test
    void marcadorTemPrioridadeSobreCatalogoExistenteELog() throws Exception {
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try {
            ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key"));
            Path catalogo = temporary.resolve("catalogo.txt");
            Path log = temporary.resolve("registos.log");
            Path marcador = temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO);
            // Simula um crash com ficheiros definitivos ainda inconsistentes.
            Files.writeString(catalogo, "catalogo ainda inconsistente");
            Files.writeString(log, "log ainda inconsistente");
            Files.writeString(marcador, "commit pendente");
            byte[] antesCatalogo = Files.readAllBytes(catalogo);
            byte[] antesLog = Files.readAllBytes(log);
            try (LeaderBot leader = new LeaderBot(temporary, 1, 64, 60_000)) {
                assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertTrue(leader.emRecuperacao());
                assertEquals(0, leader.agendamentosReconciliador());
                assertThrows(IOException.class, () -> leader.registar("a", "c", "x"));
                assertArrayEquals(antesCatalogo, Files.readAllBytes(catalogo));
                assertArrayEquals(antesLog, Files.readAllBytes(log));
                assertTrue(Files.exists(marcador));
            }
        } finally { restore("tpf.porto", portaAnterior); }
    }

    @Test
    void inventarioDuranteRecuperacaoNaoPublicaDeleteNemCriaCatalogo() throws Exception {
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try {
            ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key"));
            KeyPair keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            ReplicaRegistry registry = new ReplicaRegistry(temporary);
            assertTrue(registry.register("r1", keys.getPublic(), registry.newToken(60000)));
            try (LeaderBot leader = new LeaderBot(temporary)) {
                assertTrue(leader.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertTrue(leader.emRecuperacao());
                StoreReplica r = new StoreReplica(leader.portaHubParaTeste(), "r1", null, keys);
                try {
                    assertTrue(r.connectBlocking(3, TimeUnit.SECONDS));
                    assertTrue(r.authenticated.await(5, TimeUnit.SECONDS));
                    String id = "a".repeat(64);
                    r.send("PUB;tpf-lider;INVENTARIO;r1;ESPONTANEO;1;" + id);
                    Path eventos = temporary.resolve("eventos-lider.txt");
                    aguardarProcessamento(r, eventos, -9876);
                    assertTrue(Files.readAllLines(eventos).stream()
                            .anyMatch(l -> l.endsWith(";INVENTARIO;r1;ESPONTANEO;1;" + id)));
                    assertTrue(r.deletes.isEmpty());
                    assertTrue(Files.readAllLines(eventos).stream().noneMatch(l -> l.contains(";DELETE;")));
                    assertTrue(leader.catalogoAtual().isEmpty());
                    assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
                    assertNull(r.error.get());
                } finally { r.closeBlocking(); }
            }
        } finally { restore("tpf.porto", portaAnterior); }
    }

    // RECUPERACAO TOTAL: recolha de manifestos sem instalar o catalogo.
    private final class CenarioRecolha implements AutoCloseable {
        final String portaAnterior = System.getProperty("tpf.porto");
        final java.util.concurrent.atomic.AtomicLong relogio = new java.util.concurrent.atomic.AtomicLong(100);
        final KeyPair k1, k2;
        final LeaderBot lider;
        final Manifestos emissor;
        final Path eventos = temporary.resolve("eventos-lider.txt");
        final List<StoreReplica> ligacoes = new ArrayList<>();
        final byte[] vazio = "GERACAO;0\n".getBytes(StandardCharsets.UTF_8);
        StoreReplica r1, r2;
        long marcador = -7000;

        CenarioRecolha(boolean automatico) throws Exception {
            System.setProperty("tpf.porto", "0");
            LeaderBot criado = null;
            try {
                byte[] chave = ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key"));
                emissor = new Manifestos(temporary, new ChunkCrypto(chave));
                k1 = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
                k2 = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
                ReplicaRegistry reg = new ReplicaRegistry(temporary);
                assertTrue(reg.register("r1", k1.getPublic(), reg.newToken(60000)));
                assertTrue(reg.register("r2", k2.getPublic(), reg.newToken(60000)));
                criado = new LeaderBot(temporary, 1, 64, 60000, automatico) {
                    @Override java.util.OptionalLong rttReplica(String id, long sessao) {
                        // Ordem deterministica para os testes de fallback/interruptao total.
                        return java.util.OptionalLong.of(id.equals("r1") ? 1L : 2L);
                    }
                };
                lider = criado;
                assertTrue(lider.aguardarHubIniciado(5, TimeUnit.SECONDS));
                assertTrue(lider.emRecuperacao());
                if (!automatico) lider.iniciarRecolhaManifestos(1000, relogio::get);
                r1 = ligar("r1", k1);
                r2 = ligar("r2", k2);
                if (!automatico) lider.passoRecolhaManifestos();
                assertPedido(r1);
                assertPedido(r2);
            } catch (Exception | AssertionError erro) {
                try {
                    for (StoreReplica r : ligacoes) r.closeBlocking();
                    if (criado != null) criado.close();
                } finally { restore("tpf.porto", portaAnterior); }
                throw erro;
            }
        }

        StoreReplica ligar(String id, KeyPair chave) throws Exception {
            StoreReplica r = new StoreReplica(lider.portaHubParaTeste(), id, null, chave);
            ligacoes.add(r);
            assertTrue(r.connectBlocking(3, TimeUnit.SECONDS));
            assertTrue(r.authenticated.await(5, TimeUnit.SECONDS));
            aguardarProcessamento(r, eventos, marcador--); // SUB e HB ja processados
            return r;
        }

        void assertPedido(StoreReplica r) throws Exception {
            String recebido = r.pedidosManifesto.poll(3, TimeUnit.SECONDS);
            assertNotNull(recebido);
            assertFalse(Wire.decodeManifestoRequest(recebido).pedido().isBlank());
        }

        Wire.ManifestoMessage m(long v) throws Exception { return emissor.cifrar(v, vazio); }

        void responder(StoreReplica r, Wire.ManifestoMessage m) throws Exception {
            r.send("PUB;tpf-lider;" + Wire.encodeManifesto(m));
            aguardarProcessamento(r, eventos, marcador--);
        }

        void terminar() throws Exception {
            relogio.set(1100); // igualdade ao prazo: resposta ja nao elegivel
            lider.passoRecolhaManifestos();
            assertTrue(lider.recolhaManifestosTerminada());
            assertTrue(lider.emRecuperacao());
            assertFalse(lider.reconciliadorIniciado());
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
            assertFalse(Files.exists(temporary.resolve("registos.log")));
            assertFalse(Files.exists(temporary.resolve("manifesto-versao.txt")));
            assertTrue(lider.catalogoAtual().isEmpty());
            assertTrue(r1.deletes.isEmpty());
            assertTrue(r2.deletes.isEmpty());
        }

        long versao() { return lider.manifestoSelecionado().orElseThrow().versao(); }

        @Override public void close() throws Exception {
            try {
                for (StoreReplica r : ligacoes) r.closeBlocking();
            } finally {
                try { lider.close(); }
                finally { restore("tpf.porto", portaAnterior); }
            }
        }
    }

    @Test
    void recolhaMaiorVersaoRecebidaPrimeiro() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            byte[] novo = ("GERACAO;0\n" + "a".repeat(64)
                    + ";1;10;1024;;SELADO;\n").getBytes(StandardCharsets.UTF_8);
            c.responder(c.r1, c.emissor.cifrar(9, novo));
            c.responder(c.r2, c.m(3));
            assertTrue(c.lider.manifestoSelecionado().isEmpty());
            c.terminar();
            assertEquals(9, c.versao());
            assertArrayEquals(novo, c.lider.manifestoSelecionado().orElseThrow().catalogo());
        }
    }

    @Test
    void recolhaMaiorVersaoRecebidaUltimo() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            c.responder(c.r1, c.m(3));
            c.responder(c.r2, c.m(9));
            c.terminar();
            assertEquals(9, c.versao());
            assertEquals("r2", c.lider.manifestoSelecionado().orElseThrow().replica());
        }
    }

    @Test
    void recolhaRejeitaHashGcmVersaoForjadaEConteudoInvalido() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            c.responder(c.r1, c.m(3));
            Wire.ManifestoMessage m = c.m(9);
            byte[] dados = m.dados().clone(); dados[0] ^= 1;
            c.responder(c.r2, new Wire.ManifestoMessage(9, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), dados));
            byte[] nonce = m.nonce().clone(); nonce[0] ^= 1;
            c.responder(c.r2, new Wire.ManifestoMessage(9, m.chunkId(), m.versaoChave(), m.salt(), nonce, m.dados()));
            c.responder(c.r2, new Wire.ManifestoMessage(99, m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados()));
            c.responder(c.r2, c.emissor.cifrar(100, "invalido".getBytes(StandardCharsets.UTF_8)));
            c.terminar();
            assertEquals(3, c.versao());
            assertEquals(4, Files.readAllLines(c.eventos).stream()
                    .filter(l -> l.contains(";MANIFESTO_REJEITADO;r2;integridade_ou_formato")).count());
        }
    }

    @Test
    void recolhaRejeitaSessaoSubstituida() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            c.responder(c.r1, c.m(9));
            long antiga = c.lider.sessaoReplicaParaTeste("r1");
            StoreReplica nova = c.ligar("r1", c.k1);
            assertNotEquals(antiga, c.lider.sessaoReplicaParaTeste("r1"));
            c.lider.passoRecolhaManifestos();
            c.assertPedido(nova);
            // Simula callback antigo que passou no hub antes da troca de sessao.
            c.lider.receberManifestoRecuperacao("r1", antiga, Wire.encodeManifesto(c.m(99)));
            c.responder(nova, c.m(4));
            c.responder(c.r2, c.m(5));
            c.terminar();
            assertEquals(5, c.versao());
        }
    }

    @Test
    void recolhaRejeitaRespostaTardiaAntesEDepoisDoFecho() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            c.responder(c.r1, c.m(3));
            c.relogio.set(1100);
            c.responder(c.r2, c.m(9));
            c.terminar();
            assertEquals(3, c.versao());
            c.responder(c.r2, c.m(99));
            assertEquals(3, c.versao());
            assertEquals(2, Files.readAllLines(c.eventos).stream()
                    .filter(l -> l.contains(";MANIFESTO_REJEITADO;r2;sessao_ou_janela")).count());
        }
    }

    @Test
    void recolhaSemCandidatoMantemLiderPendente() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            c.terminar();
            assertTrue(c.lider.manifestoSelecionado().isEmpty());
            assertTrue(Files.readAllLines(c.eventos).stream()
                    .anyMatch(l -> l.endsWith(";RECUPERACAO_PENDENTE;sem_manifesto_valido")));
            assertThrows(IOException.class, () -> c.lider.registar("a", "c", "texto"));
        }
    }

    @Test
    void arranqueProducaoSolicitaManifestosSemAtivarReconciliador() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(true)) {
            assertFalse(c.lider.reconciliadorIniciado());
            assertTrue(c.lider.emRecuperacao());
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
        }
    }

    // RECUPERACAO TOTAL: catalogo temporario e inventarios dirigidos.
    private byte[] manifestoComCopia(long contador, String id) {
        return ("GERACAO;" + contador + "\n" + id + ";1;10;1024;r1;DURAVEL;1\n")
                .getBytes(StandardCharsets.UTF_8);
    }

    private String iniciarInventarios(CenarioRecolha c, byte[] bytes) throws Exception {
        c.responder(c.r1, c.emissor.cifrar(9, bytes));
        c.terminar();
        c.lider.iniciarPreparacaoRecuperacao(1000, c.relogio::get);
        c.lider.passoPreparacaoRecuperacao();
        String mensagem = c.r1.pedidosInventario.poll(3, TimeUnit.SECONDS);
        assertNotNull(mensagem);
        assertEquals(mensagem, c.r2.pedidosInventario.poll(3, TimeUnit.SECONDS));
        return Wire.decodeInventarioRequest(mensagem).pedido();
    }

    private void inventarioRecuperacao(CenarioRecolha c, StoreReplica r, String pedido,
                                       String... ids) throws Exception {
        r.send("PUB;tpf-lider;" + Wire.encodeInventario(
                new Wire.InventarioMessage(r.id, pedido, ids.length, List.of(ids))));
        aguardarProcessamento(r, c.eventos, c.marcador--);
    }

    @Test
    void preparacaoReconstruiCatalogoEAplicaInventariosSemDelete() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            String conhecido = "a".repeat(64), desconhecido = "b".repeat(64);
            String pedido = iniciarInventarios(c, manifestoComCopia(7, conhecido));
            assertEquals(1, c.lider.catalogoAtual().size());
            assertEquals(java.util.Set.of("r1"), c.lider.catalogoAtual().get(0).replicas());
            assertTrue(c.lider.catalogoAtual().get(0).durable());
            inventarioRecuperacao(c, c.r2, pedido, conhecido, desconhecido);
            // A resposta ainda nao altera sequer o catalogo temporario inicial.
            assertEquals(java.util.Set.of("r1"), c.lider.catalogoAtual().get(0).replicas());
            assertTrue(c.r2.deletes.isEmpty());
            c.relogio.addAndGet(1000);
            c.lider.passoPreparacaoRecuperacao();
            assertEquals(PreparacaoRecuperacao.Estado.CONCLUIDA, c.lider.estadoPreparacaoRecuperacao());
            assertEquals(java.util.Set.of("r1", "r2"), c.lider.catalogoAtual().get(0).replicas());
            assertEquals(1, c.lider.desconhecidosRecuperacao().size());
            assertEquals(desconhecido, c.lider.desconhecidosRecuperacao().get(0).chunkId());
            assertTrue(c.r2.deletes.isEmpty());
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
            assertFalse(Files.exists(temporary.resolve("registos.log")));
            assertFalse(Files.exists(temporary.resolve("manifesto-versao.txt")));
            try (var dirs = Files.list(temporary)) {
                Path prep = dirs.filter(x -> x.getFileName().toString().startsWith("recuperacao-arranque-"))
                        .findFirst().orElseThrow();
                ChunkCatalog reaberto = new ChunkCatalog(prep);
                assertEquals(1, reaberto.geracaoReplica(conhecido, "r1").orElseThrow());
                assertEquals(8, reaberto.geracaoReplica(conhecido, "r2").orElseThrow());
            }
            assertTrue(c.lider.emRecuperacao());
            assertFalse(c.lider.reconciliadorIniciado());
        }
    }

    @Test
    void preparacaoRejeitaInventariosAntigosDuplicadosETardios() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            String conhecido = "a".repeat(64), desconhecido = "b".repeat(64);
            String pedido = iniciarInventarios(c, manifestoComCopia(1, conhecido));
            inventarioRecuperacao(c, c.r2, "ESPONTANEO", desconhecido);
            inventarioRecuperacao(c, c.r2, "outro-pedido", conhecido);
            inventarioRecuperacao(c, c.r2, pedido, conhecido);
            inventarioRecuperacao(c, c.r2, pedido, desconhecido); // duplicado
            c.relogio.addAndGet(1000);
            inventarioRecuperacao(c, c.r1, pedido, desconhecido); // expirado, antes de fechar
            c.lider.passoPreparacaoRecuperacao();
            inventarioRecuperacao(c, c.r1, pedido, desconhecido); // depois de fechar
            assertEquals(java.util.Set.of("r1", "r2"), c.lider.catalogoAtual().get(0).replicas());
            assertTrue(c.lider.desconhecidosRecuperacao().isEmpty());
            assertTrue(c.r1.deletes.isEmpty());
            assertTrue(c.r2.deletes.isEmpty());
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
        }
    }

    @Test
    void preparacaoDescartaInventarioDeSessaoSubstituida() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            String conhecido = "a".repeat(64);
            String pedido = iniciarInventarios(c, manifestoComCopia(1, conhecido));
            inventarioRecuperacao(c, c.r2, pedido, conhecido);
            StoreReplica nova = c.ligar("r2", c.k2);
            c.lider.passoPreparacaoRecuperacao();
            assertEquals("INVENTARIO?;" + pedido, nova.pedidosInventario.poll(3, TimeUnit.SECONDS));
            inventarioRecuperacao(c, nova, pedido); // a nova sessao nao anuncia o chunk
            c.relogio.addAndGet(1000);
            c.lider.passoPreparacaoRecuperacao();
            assertEquals(java.util.Set.of("r1"), c.lider.catalogoAtual().get(0).replicas());
            assertTrue(c.lider.desconhecidosRecuperacao().isEmpty());
            assertTrue(nova.deletes.isEmpty());
        }
    }

    @Test
    void preparacaoFalhaPersistenciaPreservaFicheirosDefinitivos() throws Exception {
        // Falha deterministica na instalacao do lote temporario, depois de aplicar a copia.
        Path prep = Files.createDirectory(temporary.resolve("prep"));
        Path definitivo = temporary.resolve("catalogo.txt");
        Path log = temporary.resolve("registos.log");
        byte[] anterior = "catalogo anterior".getBytes(StandardCharsets.UTF_8);
        byte[] historico = "registos anteriores".getBytes(StandardCharsets.UTF_8);
        Files.write(definitivo, anterior);
        Files.write(log, historico);
        java.util.concurrent.atomic.AtomicBoolean falhar = new java.util.concurrent.atomic.AtomicBoolean();
        ChunkCatalog catalogo = new ChunkCatalog(prep, (origem, destino) -> {
            if (falhar.get()) throw new AtomicMoveNotSupportedException(origem.toString(), destino.toString(), "teste");
            Files.move(origem, destino, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        });
        String conhecido = "a".repeat(64);
        var relogio = new java.util.concurrent.atomic.AtomicLong(100);
        var recolha = new PreparacaoRecuperacao(prep, catalogo, manifestoComCopia(1, conhecido), 1000, relogio::get);
        byte[] preparado = Files.readAllBytes(prep.resolve("catalogo.txt"));
        assertTrue(recolha.solicitar("r2", 2));
        assertTrue(recolha.aceitar("r2", 2, new Wire.InventarioMessage("r2", recolha.pedido(), 1, List.of(conhecido))));
        relogio.set(1100);
        var lote = recolha.fechar(java.util.Map.of("r2", 2L)).orElseThrow();
        falhar.set(true);
        assertThrows(AtomicMoveNotSupportedException.class, () -> recolha.aplicar(lote));
        assertEquals(PreparacaoRecuperacao.Estado.FALHOU, recolha.estado());
        assertArrayEquals(preparado, Files.readAllBytes(prep.resolve("catalogo.txt")));
        assertArrayEquals(anterior, Files.readAllBytes(definitivo));
        assertArrayEquals(historico, Files.readAllBytes(log));
        assertEquals(java.util.Set.of("r1"), catalogo.get(conhecido).replicas());
        assertTrue(recolha.desconhecidos().isEmpty());
    }

    // RECUPERACAO TOTAL: validar todos os chunks antes de instalar ficheiros definitivos.
    private ChunkCrypto.Sealed prepararChunkTotal(CenarioRecolha c) throws Exception {
        Chunk chunk = new Chunk();
        chunk.adicionar(new Registo(1, 123, "autor", "arquivo", "primeiro"));
        chunk.adicionar(new Registo(2, 124, "autor", "arquivo", "segundo"));
        ChunkCrypto crypto = new ChunkCrypto(ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key")));
        ChunkCrypto.Sealed selado = crypto.seal(chunk.serializar(1024));
        String manifesto = "GERACAO;1\n" + selado.id() + ";1;2;" + selado.ciphertext().length + ";r1;DURAVEL;1\n";
        String pedido = iniciarInventarios(c, manifesto.getBytes(StandardCharsets.UTF_8));
        inventarioRecuperacao(c, c.r2, pedido, selado.id(), "b".repeat(64));
        c.relogio.addAndGet(1000);
        c.lider.passoPreparacaoRecuperacao();
        assertEquals(PreparacaoRecuperacao.Estado.CONCLUIDA, c.lider.estadoPreparacaoRecuperacao());
        return selado;
    }

    @Test
    void recuperacaoTotalValidaChunksInstalaEContinuaLsn() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            var selado = prepararChunkTotal(c);
            c.r1.fonteFetch = c.r2.fonteFetch = selado;
            c.r1.corromperFetch = true;
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
            assertTrue(c.r2.deletes.isEmpty());
            c.lider.recuperarTudo();
            assertFalse(c.lider.emRecuperacao());
            assertNotNull(c.r1.pedidosFetch.poll(3, TimeUnit.SECONDS));
            assertNotNull(c.r2.pedidosFetch.poll(3, TimeUnit.SECONDS));
            assertTrue(Files.readAllLines(c.eventos).stream().anyMatch(x -> x.endsWith(";INTEGRIDADE;" + selado.id() + ";r1")));
            assertFalse(c.lider.reconciliadorIniciado()); // construtor isolado
            assertFalse(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
            assertEquals(9, c.lider.versaoManifestoAtual());
            assertEquals(List.of(1L, 2L), Files.readAllLines(temporary.resolve("registos.log"))
                    .stream().map(Registo::daLinhaLog).map(Registo::lsn).toList());
            assertEquals(8, Files.readAllLines(temporary.resolve("desafios.txt")).size());
            assertEquals(1, new ChunkCatalog(temporary).all().size());
            assertTrue(Files.readAllLines(c.eventos).stream().anyMatch(x -> x.endsWith(";RECUPERADO;1;2;2")));
            assertEquals(3L, c.lider.registar("autor", "arquivo", "terceiro").lsn());
            assertEquals(3L, Registo.daLinhaLog(Files.readAllLines(temporary.resolve("registos.log")).get(2)).lsn());
            assertTrue(c.lider.publicarManifesto().orElseThrow() > 9);
            // O inventario de recuperacao nao autoriza DELETE; so um pedido novo.
            String novo = c.r2.pedidosInventario.poll(3, TimeUnit.SECONDS);
            assertNotNull(novo);
            assertTrue(c.r2.deletes.isEmpty());
            inventarioRecuperacao(c, c.r2, Wire.decodeInventarioRequest(novo).pedido(), selado.id(), "b".repeat(64));
            assertEquals("DELETE;" + "b".repeat(64), c.r2.deletes.poll(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void recuperacaoTotalDeProducaoAgendaReconciliadorSoDepoisDoCommit() throws Exception {
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        var relogioManifesto = new java.util.concurrent.atomic.AtomicLong(100);
        var relogioInventario = new java.util.concurrent.atomic.AtomicLong(100);
        CountDownLatch antesUltimoMove = new CountDownLatch(1);
        CountDownLatch permitirUltimoMove = new CountDownLatch(1);
        CountDownLatch terminou = new CountDownLatch(1);
        AtomicReference<Throwable> falha = new AtomicReference<>();
        List<String> ficheiros = List.of("catalogo.txt", "registos.log",
                "manifesto-versao.txt", "desafios.txt", "desafios-usados.txt");
        Path marcador = temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO);
        Path eventos = temporary.resolve("eventos-lider.txt");
        try {
            byte[] chave = ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key"));
            ChunkCrypto crypto = new ChunkCrypto(chave);
            Chunk chunk = new Chunk();
            Registo esperado = new Registo(1, 123, "autor", "arquivo", "recuperado");
            chunk.adicionar(esperado);
            ChunkCrypto.Sealed selado = crypto.seal(chunk.serializar(1024));
            byte[] manifesto = ("GERACAO;1\n" + selado.id() + ";1;1;"
                    + selado.ciphertext().length + ";r1;DURAVEL;1\n").getBytes(StandardCharsets.UTF_8);
            Manifestos emissor = new Manifestos(temporary, crypto);
            KeyPair keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            ReplicaRegistry registry = new ReplicaRegistry(temporary);
            assertTrue(registry.register("r1", keys.getPublic(), registry.newToken(60000)));

            // Construtor PUBLICO: iniciarAutomaticamente=true. Apenas os relogios
            // das janelas e o movimento atomico sao controlados pelo teste.
            try (LeaderBot lider = new LeaderBot(temporary, 4096, 1024, 60000) {
                @Override synchronized void iniciarRecolhaManifestos(long prazo,
                                                                     java.util.function.LongSupplier relogio) {
                    super.iniciarRecolhaManifestos(1000, relogioManifesto::get);
                }

                @Override void iniciarPreparacaoRecuperacao(long prazo,
                                                            java.util.function.LongSupplier relogio) throws IOException {
                    super.iniciarPreparacaoRecuperacao(1000, relogioInventario::get);
                }

                @Override void recuperarTudo() throws IOException, InterruptedException {
                    try {
                        super.recuperarTudo((origem, destino) -> {
                            if (destino.getFileName().toString().equals("desafios-usados.txt")) {
                                antesUltimoMove.countDown();
                                try {
                                    if (!permitirUltimoMove.await(10, TimeUnit.SECONDS))
                                        throw new IOException("Teste nao libertou o ultimo movimento");
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException("Movimento interrompido", e);
                                }
                            }
                            Files.move(origem, destino, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                        });
                    } catch (IOException | InterruptedException | RuntimeException | AssertionError e) {
                        falha.set(e);
                        throw e;
                    } finally {
                        terminou.countDown();
                    }
                }

                @Override void iniciarReconciliador() {
                    // Verificar o estado no proprio ponto de agendamento, antes de qualquer ronda.
                    assertFalse(emRecuperacao());
                    assertFalse(Files.exists(marcador));
                    for (String nome : ficheiros)
                        assertTrue(Files.isRegularFile(temporary.resolve(nome)), nome);
                    assertTrue(catalogoAtual().stream().anyMatch(c -> c.id().equals(selado.id())));
                    super.iniciarReconciliador();
                }
            }) {
                StoreReplica replica = null;
                try {
                    assertTrue(lider.aguardarHubIniciado(5, TimeUnit.SECONDS));
                    assertTrue(lider.emRecuperacao());
                    assertFalse(lider.reconciliadorIniciado());
                    assertEquals(0, lider.agendamentosReconciliador());
                    replica = new StoreReplica(lider.portaHubParaTeste(), "r1", null, keys);
                    replica.fonteFetch = selado;
                    assertTrue(replica.connectBlocking(3, TimeUnit.SECONDS));
                    assertTrue(replica.authenticated.await(5, TimeUnit.SECONDS));
                    assertNotNull(replica.pedidosManifesto.poll(5, TimeUnit.SECONDS));
                    replica.send("PUB;tpf-lider;" + Wire.encodeManifesto(emissor.cifrar(9, manifesto)));
                    aguardarProcessamento(replica, eventos, -8101);
                    relogioManifesto.set(1100);
                    String pedido = replica.pedidosInventario.poll(5, TimeUnit.SECONDS);
                    assertNotNull(pedido);
                    replica.send("PUB;tpf-lider;" + Wire.encodeInventario(new Wire.InventarioMessage(
                            "r1", Wire.decodeInventarioRequest(pedido).pedido(), 1, List.of(selado.id()))));
                    aguardarProcessamento(replica, eventos, -8102);
                    relogioInventario.set(1100);

                    // A finalizacao e iniciada pelo executor de producao, nao pelo teste.
                    assertTrue(antesUltimoMove.await(10, TimeUnit.SECONDS),
                            () -> "Commit nao chegou ao ultimo movimento: " + falha.get());
                    assertNotNull(replica.pedidosFetch.poll(3, TimeUnit.SECONDS));
                    assertTrue(Files.exists(marcador));
                    for (String nome : ficheiros.subList(0, 4))
                        assertTrue(Files.isRegularFile(temporary.resolve(nome)), nome);
                    assertFalse(Files.exists(temporary.resolve("desafios-usados.txt")));
                    assertTrue(lider.emRecuperacao());
                    assertFalse(lider.reconciliadorIniciado());
                    assertEquals(0, lider.agendamentosReconciliador());
                    assertFalse(lider.rondaReconciliacao());
                    assertTrue(replica.deletes.isEmpty());

                    permitirUltimoMove.countDown();
                    assertTrue(terminou.await(10, TimeUnit.SECONDS));
                    assertNull(falha.get(), () -> "Falha da recuperacao: " + falha.get());
                    assertFalse(lider.emRecuperacao());
                    assertFalse(Files.exists(marcador));
                    assertTrue(lider.reconciliadorIniciado());
                    assertEquals(1, lider.agendamentosReconciliador());
                    assertEquals(List.of(esperado), Files.readAllLines(temporary.resolve("registos.log"))
                            .stream().map(Registo::daLinhaLog).toList());
                    assertTrue(Files.readAllLines(eventos).stream().anyMatch(x -> x.endsWith(";RECUPERADO;1;1;1")));
                    lider.iniciarReconciliador();
                    assertEquals(1, lider.agendamentosReconciliador());
                    assertNull(replica.error.get());
                } finally {
                    // Mesmo uma assercao falhada nao deixa a thread de recuperacao bloqueada.
                    permitirUltimoMove.countDown();
                    if (replica != null) replica.closeBlocking();
                }
            }
        } finally {
            restore("tpf.porto", portaAnterior);
        }
    }

    @Test
    void recuperacaoTotalSemChunkValidoPreservaDefinitivos() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            var selado = prepararChunkTotal(c);
            c.r1.fonteFetch = c.r2.fonteFetch = selado;
            c.r1.corromperFetch = c.r2.corromperFetch = true;
            Path log = temporary.resolve("registos.log");
            Files.writeString(log, "historico anterior");
            byte[] antes = Files.readAllBytes(log);
            assertThrows(IOException.class, c.lider::recuperarTudo);
            assertArrayEquals(antes, Files.readAllBytes(log));
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
            assertFalse(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
            assertTrue(c.lider.emRecuperacao());
            assertTrue(c.r2.deletes.isEmpty());
            assertFalse(c.lider.reconciliadorIniciado());
        }
    }

    @Test
    void recuperacaoTotalRetomaDepoisDeFalhaEntreSubstituicoes() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            var selado = prepararChunkTotal(c);
            c.r1.fonteFetch = c.r2.fonteFetch = selado;
            assertThrows(IOException.class, () -> c.lider.recuperarTudo((origem, destino) -> {
                if (destino.getFileName().toString().equals("registos.log")) throw new IOException("crash simulado");
                Files.move(origem, destino, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }));
            assertTrue(Files.exists(temporary.resolve("catalogo.txt")));
            assertFalse(Files.exists(temporary.resolve("registos.log")));
            assertTrue(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
            assertTrue(c.lider.emRecuperacao());
            assertThrows(IOException.class, () -> c.lider.registar("a", "c", "x"));
            assertTrue(c.r2.deletes.isEmpty());
        }
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot novo = new LeaderBot(temporary, 4096, 1024, 60000, false)) {
            assertTrue(novo.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertFalse(novo.emRecuperacao());
            assertFalse(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
            assertEquals(9, novo.versaoManifestoAtual());
            assertEquals(3L, novo.registar("autor", "arquivo", "apos reinicio").lsn());
        } finally { restore("tpf.porto", portaAnterior); }
    }

    @Test
    void recuperacaoTotalInterrompidaDuranteFetchNaoInstala() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            prepararChunkTotal(c);
            ExecutorService e = Executors.newSingleThreadExecutor();
            try {
                Future<?> f = e.submit(() -> { c.lider.recuperarTudo(); return null; });
                assertNotNull(c.r1.pedidosFetch.poll(3, TimeUnit.SECONDS));
                assertThrows(IOException.class, () -> c.lider.registar("a", "c", "concorrente"));
                f.cancel(true);
                e.shutdown();
                assertTrue(e.awaitTermination(5, TimeUnit.SECONDS));
                assertTrue(c.lider.emRecuperacao());
                assertEquals(0, c.lider.pedidosFetchPendentes());
                assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
                assertFalse(Files.exists(temporary.resolve("registos.log")));
                assertFalse(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
                assertTrue(c.r2.deletes.isEmpty());
            } finally { e.shutdownNow(); }
        }
    }

    @Test
    void recuperacaoTotalMarcadorAdulteradoNaoSubstituiDefinitivos() throws Exception {
        try (CenarioRecolha c = new CenarioRecolha(false)) {
            var selado = prepararChunkTotal(c);
            c.r1.fonteFetch = c.r2.fonteFetch = selado;
            assertThrows(IOException.class, () -> c.lider.recuperarTudo((origem, destino) -> {
                throw new IOException("falha antes da primeira substituicao");
            }));
            var commit = CommitRecuperacao.ler(temporary);
            Files.writeString(commit.pasta().resolve("registos.log"), "adulterado");
            assertTrue(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
        }
        String portaAnterior = System.getProperty("tpf.porto");
        System.setProperty("tpf.porto", "0");
        try (LeaderBot novo = new LeaderBot(temporary, 4096, 1024, 60000, false)) {
            assertTrue(novo.aguardarHubIniciado(5, TimeUnit.SECONDS));
            assertTrue(novo.emRecuperacao());
            assertFalse(Files.exists(temporary.resolve("catalogo.txt")));
            assertFalse(Files.exists(temporary.resolve("registos.log")));
            assertTrue(Files.exists(temporary.resolve(LeaderBot.MARCADOR_RECUPERACAO)));
            assertThrows(IOException.class, () -> novo.registar("a", "c", "x"));
        } finally { restore("tpf.porto", portaAnterior); }
    }

    // TESTE 1 - REPLICACAO

    @Test
    void sealedChunkIsStoredAndConfirmedByThreeAuthenticatedReplicas()
            throws Exception {

        int port = portaLivre();

        String oldPort = System.getProperty("tpf.porto");
        String oldAck = System.getProperty("tpf.ackTimeoutMs");
        String oldMargin = System.getProperty("tpf.margemBytes");

        System.setProperty("tpf.porto", Integer.toString(port));
        System.setProperty("tpf.ackTimeoutMs", "150");
        System.setProperty("tpf.margemBytes", "0");

        LeaderBot leader = null;

        List<StoreReplica> replicas = new ArrayList<>();

        try {

            leader = new LeaderBot(temporary, 1, 64, 60_000, false);

            for (int i = 1; i <= 3; i++) {

                StoreReplica replica = new StoreReplica(
                        port,
                        "r" + i,
                        leader.gerarTokenReplica());

                replicas.add(replica);

                assertTrue(replica.connectBlocking(
                        3, TimeUnit.SECONDS));
            }

            for (StoreReplica replica : replicas) {

                assertTrue(replica.authenticated.await(
                        5, TimeUnit.SECONDS));
            }

            Thread.sleep(100);

            leader.registar(
                    "teste",
                    "arquivo",
                    "registo replicado");

            long end = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(5);

            ChunkCatalog.Snapshot entry = null;

            while (System.nanoTime() < end) {

                List<ChunkCatalog.Snapshot> catalogue =
                        leader.catalogoAtual();

                if (!catalogue.isEmpty()) {

                    entry = catalogue.get(0);

                    if (entry.durable()
                            && entry.replicas().size() == 3) {
                        break;
                    }
                }

                Thread.sleep(25);
            }

            assertNotNull(entry);
            assertTrue(entry.durable());
            assertEquals(3, entry.replicas().size());

            for (StoreReplica replica : replicas) {

                assertEquals(1, replica.stores);
                assertTrue(replica.deletes.isEmpty());

                assertNull(
                        replica.error.get(),
                        replica.error.get() == null
                                ? ""
                                : replica.error.get().toString());
            }

        } finally {

            for (StoreReplica replica : replicas)
                replica.close();

            if (leader != null)
                leader.close();

            restore("tpf.porto", oldPort);
            restore("tpf.ackTimeoutMs", oldAck);
            restore("tpf.margemBytes", oldMargin);
        }
    }


    // TESTE 2 - INVENTARIO E CATALOGO

    @Test
    void inventarioAssociaConhecidoEApagaDesconhecido()
            throws Exception {

        int port = portaLivre();

        String oldPort = System.getProperty("tpf.porto");

        System.setProperty(
                "tpf.porto", Integer.toString(port));

        LeaderBot leader = null;
        StoreReplica replica = null;

        String conhecido = "a".repeat(64);
        String desconhecido = "b".repeat(64);

        try {

            ChunkCatalog catalogo =
                    new ChunkCatalog(temporary);

            catalogo.add(conhecido, 1, 10, 1024);

            leader = new LeaderBot(
                    temporary, 1, 64, 60_000, false);

            replica = new StoreReplica(
                    port,
                    "r1",
                    leader.gerarTokenReplica());

            assertTrue(replica.connectBlocking(
                    5, TimeUnit.SECONDS));

            assertTrue(replica.authenticated.await(
                    5, TimeUnit.SECONDS));

            replica.send(
                    "PUB;tpf-lider;INVENTARIO;r1;ESPONTANEO;2;"
                            + conhecido + "," + desconhecido);

            assertEquals(
                    "DELETE;" + desconhecido,
                    replica.deletes.poll(
                            3, TimeUnit.SECONDS));

            assertTrue(leader.catalogoAtual().stream()
                    .anyMatch(entry ->
                            entry.id().equals(conhecido)
                                    && entry.replicas().contains("r1")));

            assertFalse(leader.catalogoAtual().stream()
                    .anyMatch(entry ->
                            entry.id().equals(desconhecido)));

            assertNull(replica.deletes.poll(
                    300, TimeUnit.MILLISECONDS));

            assertNull(replica.error.get());

        } finally {

            if (replica != null)
                replica.closeBlocking();

            if (leader != null)
                leader.close();

            restore("tpf.porto", oldPort);
        }
    }


    // TESTE 3 - REGRESSO

    @Test
    void regressoRegistadoUmaVezPorCicloDeFalha()
            throws Exception {

        int port = portaLivre();

        String oldPort = System.getProperty("tpf.porto");

        System.setProperty(
                "tpf.porto", Integer.toString(port));

        LeaderBot leader = null;
        StoreReplica replica = null;

        Path eventos =
                temporary.resolve("eventos-lider.txt");

        KeyPair keys = KeyPairGenerator
                .getInstance("Ed25519")
                .generateKeyPair();

        try {

            leader = new LeaderBot(
                    temporary, 1, 64, 60_000, false);

            // PRIMEIRA ENTRADA

            replica = new StoreReplica(
                    port,
                    "r1",
                    leader.gerarTokenReplica(),
                    keys);

            assertTrue(replica.connectBlocking(
                    5, TimeUnit.SECONDS));

            assertTrue(replica.authenticated.await(
                    5, TimeUnit.SECONDS));

            replica.send(
                    "PUB;tpf-lider;INVENTARIO;r1;ESPONTANEO;0;");

            aguardarProcessamento(
                    replica, eventos, -1);

            assertTrue(Files.readAllLines(eventos)
                    .stream()
                    .anyMatch(linha ->
                            linha.endsWith(
                                    ";INVENTARIO;r1;ESPONTANEO;0;")));

            assertEquals(0, contarRegressos(eventos));


            // DOIS CICLOS DE FALHA E REGRESSO

            for (int ciclo = 1; ciclo <= 2; ciclo++) {

                replica.closeBlocking();

                leader.monitorizarReplicas(
                        System.currentTimeMillis()
                                + Settings.load().mortaMs() + 1);

                long mortes = Files.readAllLines(eventos)
                        .stream()
                        .filter(linha ->
                                linha.contains("ESTADO r1 ")
                                        && linha.endsWith("-> MORTA"))
                        .count();

                assertEquals(ciclo, mortes);

                long snapshots = Files.readAllLines(eventos).stream()
                        .filter(linha -> linha.contains(";REPLICA_MORTA;r1;"))
                        .count();
                assertEquals(ciclo, snapshots);
                assertEquals(
                        ciclo - 1,
                        contarRegressos(eventos));


                // RECONEXAO

                replica = new StoreReplica(
                        port, "r1", null, keys);

                assertTrue(replica.connectBlocking(
                        3, TimeUnit.SECONDS));

                assertTrue(replica.authenticated.await(
                        5, TimeUnit.SECONDS));

                replica.send(
                        "PUB;tpf-lider;INVENTARIO;r1;ESPONTANEO;0;");

                aguardarProcessamento(
                        replica,
                        eventos,
                        -(ciclo * 10));

                assertEquals(
                        ciclo,
                        contarRegressos(eventos));


                // SEGUNDO INVENTARIO VALIDO

                String pedido = leader.pedirInventarios();

                assertEquals(
                        "INVENTARIO?;" + pedido,
                        replica.pedidosInventario.poll(
                                3, TimeUnit.SECONDS));

                replica.send(
                        "PUB;tpf-lider;INVENTARIO;r1;"
                                + pedido + ";0;");

                aguardarProcessamento(
                        replica,
                        eventos,
                        -(ciclo * 10 + 1));

                assertTrue(Files.readAllLines(eventos)
                        .stream()
                        .anyMatch(linha ->
                                linha.contains(
                                        ";INVENTARIO;r1;"
                                                + pedido + ";0;")));

                assertEquals(
                        ciclo,
                        contarRegressos(eventos));

                assertNull(replica.error.get());
            }

        } finally {

            if (replica != null && replica.isOpen())
                replica.closeBlocking();

            if (leader != null)
                leader.close();

            restore("tpf.porto", oldPort);
        }
    }


    // TESTE 4 - FALHA DE PERSISTENCIA ATOMICA

    @Test
    void falhaAtomicaPreservaDesafiosECatalogo()
            throws Exception {

        int port = portaLivre();

        String oldPort = System.getProperty("tpf.porto");

        System.setProperty(
                "tpf.porto", Integer.toString(port));

        LeaderBot leader = null;

        try {

            ChunkCrypto crypto =
                    new ChunkCrypto(new byte[32]);

            ChunkCrypto.Sealed primeiro =
                    crypto.seal(new byte[4096]);

            DesafiosPosse normal =
                    new DesafiosPosse(temporary);

            normal.gerar(primeiro);

            Path ficheiro =
                    temporary.resolve("desafios.txt");

            byte[] antes = Files.readAllBytes(ficheiro);

            assertEquals(
                    8,
                    Files.readAllLines(ficheiro).size());

            AtomicReference<Path> temporarioCriado =
                    new AtomicReference<>();

            DesafiosPosse comFalha = new DesafiosPosse(
                    temporary,
                    (origem, destino) -> {

                        temporarioCriado.set(origem);

                        assertTrue(Files.exists(origem));

                        throw new AtomicMoveNotSupportedException(
                                origem.toString(),
                                destino.toString(),
                                "Falha simulada");
                    });

            leader = new LeaderBot(
                    temporary,
                    1,
                    64,
                    60_000,
                    comFalha);

            LeaderBot liderTeste = leader;

            assertTrue(liderTeste.catalogoAtual().isEmpty());

            assertThrows(
                    AtomicMoveNotSupportedException.class,
                    () -> liderTeste.registar(
                            "teste",
                            "arquivo",
                            "registo com falha atomica"));

            assertArrayEquals(
                    antes,
                    Files.readAllBytes(ficheiro));

            assertEquals(
                    8,
                    Files.readAllLines(ficheiro).size());

            assertTrue(liderTeste.catalogoAtual().isEmpty());

            assertNotNull(temporarioCriado.get());

            assertFalse(
                    Files.exists(temporarioCriado.get()));

            try (var ficheiros = Files.list(temporary)) {

                assertFalse(ficheiros.anyMatch(path ->
                        path.getFileName().toString()
                                .startsWith("desafios-")
                                && path.getFileName().toString()
                                .endsWith(".tmp")));
            }

        } finally {

            try {

                if (leader != null)
                    leader.close();

            } finally {

                restore("tpf.porto", oldPort);
            }
        }
    }


    // TESTE 5 - RESPOSTA POSSE CORRETA E DUPLICADA

    @Test
    void posseCorretaPreservaCopia()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            String desafio = c.pedir();

            c.responder(desafio, true, -101);

            assertTrue(c.temCopia());

            assertEquals(1, c.contar("POSSE_OK"));

            assertEquals(0, c.contar("POSSE_FALHOU"));

            // Repetir a resposta.

            c.responder(desafio, true, -102);

            assertEquals(1, c.contar("POSSE_OK"));

            assertEquals(1, c.contar("POSSE_REJEITADO"));

            assertTrue(c.temCopia());

            // Timeout posterior nao produz efeito.

            c.expirar(desafio);

            assertEquals(0, c.contar("POSSE_FALHOU"));
        }
    }


    // TESTE 6 - RESPOSTA POSSE INCORRETA

    @Test
    void posseIncorretaRemoveCopiaUmaVez()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            String desafio = c.pedir();

            c.responder(desafio, false, -101);

            assertFalse(c.temCopia());

            assertEquals(1, c.contar("POSSE_FALHOU"));

            // Resposta repetida.

            c.responder(desafio, false, -102);

            c.expirar(desafio);

            assertEquals(1, c.contar("POSSE_FALHOU"));

            assertFalse(c.temCopia());
        }
    }


    // TESTE 7 - TIMEOUT E RESPOSTA TARDIA

    @Test
    void timeoutPosseRemoveCopia()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            String desafio = c.pedir();

            c.expirar(desafio);

            assertFalse(c.temCopia());

            assertEquals(1, c.contar("POSSE_FALHOU"));

            // Resposta correta chega demasiado tarde.

            c.responder(desafio, true, -101);

            assertEquals(0, c.contar("POSSE_OK"));

            assertEquals(1, c.contar("POSSE_REJEITADO"));

            c.expirar(desafio);

            assertEquals(1, c.contar("POSSE_FALHOU"));
        }
    }


    // TESTE 8 - FALHA DE PUBLICACAO

    @Test
    void falhaPublicacaoPosseNaoRemoveCopia()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            c.falharPublicacao = true;

            assertTrue(c.leader.pedirPosse(
                    c.selado.id(), "r1").isEmpty());

            assertTrue(c.temCopia());

            assertEquals(1, c.contar("POSSE_ERRO"));

            assertEquals(0, c.contar("POSSE_FALHOU"));

            // O nonce permanece consumido.

            assertEquals(1, Files.readAllLines(
                    temporary.resolve(
                            "desafios-usados.txt")).size());

            // Confirmar que o pedido cancelado nao
            // produz efeitos mesmo quando expira.

            assertNotNull(c.ultimaPublicacao);

            c.expirar(c.ultimaPublicacao);

            assertTrue(c.temCopia());

            assertEquals(1, c.contar("POSSE_ERRO"));

            assertEquals(0, c.contar("POSSE_FALHOU"));
        }
    }


    // TESTE 9 - RESPOSTA ANTIGA APOS REPARACAO

    @Test
    void respostaPosseAntigaNaoRemoveCopiaReparada()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            long g1 = c.catalogo.geracaoReplica(
                    c.selado.id(), "r1").orElseThrow();

            String desafio = c.pedir();

            assertTrue(c.catalogo.removerReplica(
                    c.selado.id(), "r1"));

            c.catalogo.ack(c.selado.id(), "r1", 1);

            long g2 = c.catalogo.geracaoReplica(
                    c.selado.id(), "r1").orElseThrow();

            assertTrue(g2 > g1);

            c.responder(desafio, false, -101);

            assertTrue(c.temCopia());

            assertEquals(
                    g2,
                    c.catalogo.geracaoReplica(
                                    c.selado.id(), "r1")
                            .orElseThrow());

            assertEquals(0, c.contar("POSSE_FALHOU"));

            assertEquals(
                    1,
                    c.contar("POSSE_DESATUALIZADA"));
        }
    }


    // TESTE 10 - TIMEOUT ANTIGO APOS REPARACAO

    @Test
    void timeoutAntigoNaoRemoveCopiaReparada()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            long g1 = c.catalogo.geracaoReplica(
                    c.selado.id(), "r1").orElseThrow();

            String desafio = c.pedir();

            assertTrue(c.catalogo.removerReplica(
                    c.selado.id(), "r1"));

            c.catalogo.ack(c.selado.id(), "r1", 1);

            long g2 = c.catalogo.geracaoReplica(
                    c.selado.id(), "r1").orElseThrow();

            assertTrue(g2 > g1);

            c.expirar(desafio);

            assertTrue(c.temCopia());

            assertEquals(
                    g2,
                    c.catalogo.geracaoReplica(
                                    c.selado.id(), "r1")
                            .orElseThrow());

            assertEquals(0, c.contar("POSSE_FALHOU"));

            assertEquals(
                    1,
                    c.contar("POSSE_DESATUALIZADA"));
        }
    }


    // TESTE 11 - RESPOSTA ANTES DA FALHA DE PUBLICACAO

    @Test
    void respostaConcluidaPrevaleceSobreFalhaPublicacao()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            c.responderAntesDeFalhar = true;

            assertTrue(c.leader.pedirPosse(
                    c.selado.id(), "r1").isEmpty());

            // A resposta ja concluiu o pedido.
            // O cancelamento posterior nao deve
            // produzir um segundo resultado.

            assertEquals(1, c.contar("POSSE_OK"));

            assertEquals(0, c.contar("POSSE_ERRO"));

            assertEquals(0, c.contar("POSSE_FALHOU"));

            assertTrue(c.temCopia());

            assertNotNull(c.ultimaPublicacao);

            c.expirar(c.ultimaPublicacao);

            assertEquals(1, c.contar("POSSE_OK"));

            assertEquals(0, c.contar("POSSE_FALHOU"));
        }
    }

    // TESTE 12 - REPARACAO ANTES DO REGISTO POSSE

    @Test
    void posseRevalidaGeracaoAntesDePublicar()
            throws Exception {

        try (CenarioPosse c = new CenarioPosse()) {

            long g1 = c.catalogo.geracaoReplica(
                            c.selado.id(), "r1")
                    .orElseThrow();

            c.desafioPreparado =
                    new CountDownLatch(1);

            c.continuarRegisto =
                    new CountDownLatch(1);

            ExecutorService executor =
                    Executors.newSingleThreadExecutor();

            try {

                // Iniciar a preparacao do desafio.

                Future<String> futuro =
                        executor.submit(c::pedir);

                // Esperar ate o desafio estar preparado,
                // mas ainda nao registado.

                assertTrue(
                        c.desafioPreparado.await(
                                3, TimeUnit.SECONDS));

                assertNull(c.ultimaPublicacao);

                // Simular a confirmacao de uma reparacao
                // atraves de um ACK.

                synchronized (c.leader) {

                    c.catalogo.ack(
                            c.selado.id(), "r1", 1);
                }

                long g2 = c.catalogo.geracaoReplica(
                                c.selado.id(), "r1")
                        .orElseThrow();

                assertTrue(g2 > g1);

                // Permitir o registo e a publicacao.

                c.continuarRegisto.countDown();

                String desafio =
                        futuro.get(5, TimeUnit.SECONDS);

                assertNotNull(desafio);

                assertTrue(c.temCopia());

                assertEquals(
                        g2,
                        c.catalogo.geracaoReplica(
                                        c.selado.id(), "r1")
                                .orElseThrow());

                // A resposta incorreta deve agora
                // invalidar G2, porque o desafio foi
                // registado depois da reparacao.

                c.responder(desafio, false, -103);

                assertFalse(c.temCopia());

                assertEquals(
                        1,
                        c.contar("POSSE_FALHOU"));

                assertEquals(
                        0,
                        c.contar("POSSE_DESATUALIZADA"));

                // Confirmar a geracao no evento.

                assertTrue(
                        Files.readAllLines(c.eventos)
                                .stream()
                                .anyMatch(linha ->
                                        linha.contains(
                                                ";POSSE_FALHOU;")
                                                && linha.endsWith(
                                                ";" + g2
                                                        + ";INCORRETA")));

                // Um timeout posterior nao produz
                // um segundo resultado.

                c.expirar(desafio);

                assertEquals(
                        1,
                        c.contar("POSSE_FALHOU"));

            } finally {

                c.continuarRegisto.countDown();

                executor.shutdownNow();

                assertTrue(executor.awaitTermination(
                        5, TimeUnit.SECONDS));
            }
        }
    }


    // CENARIO AUXILIAR PARA OS TESTES POSSE

    private final class CenarioPosse
            implements AutoCloseable {

        final String oldPort =
                System.getProperty("tpf.porto");

        final String oldAck =
                System.getProperty("tpf.ackTimeoutMs");

        final Path eventos =
                temporary.resolve("eventos-lider.txt");

        ChunkCatalog catalogo;
        ChunkCrypto.Sealed selado;

        LeaderBot leader;
        StoreReplica replica;

        boolean falharPublicacao;
        boolean responderAntesDeFalhar;

        String ultimaPublicacao;

        CountDownLatch desafioPreparado;

        CountDownLatch continuarRegisto;

        CenarioPosse() throws Exception {

            try {

                int port = portaLivre();

                System.setProperty(
                        "tpf.porto",
                        Integer.toString(port));

                System.setProperty(
                        "tpf.ackTimeoutMs", "60000");

                ChunkCrypto crypto =
                        new ChunkCrypto(new byte[32]);

                selado = crypto.seal(new byte[4096]);

                catalogo = new ChunkCatalog(temporary);

                catalogo.add(
                        selado.id(), 1, 10,
                        selado.ciphertext().length);

                catalogo.ack(selado.id(), "r1", 1);

                DesafiosPosse desafios =
                        new DesafiosPosse(temporary);

                desafios.gerar(selado);

                leader = new LeaderBot(
                        temporary,
                        1,
                        64,
                        60_000,
                        desafios,
                        catalogo) {

                    @Override
                    void antesRegistarPosse() throws IOException {

                        if (desafioPreparado == null
                                || continuarRegisto == null) {

                            return;
                        }

                        desafioPreparado.countDown();

                        try {

                            if (!continuarRegisto.await(
                                    5, TimeUnit.SECONDS)) {

                                throw new IOException(
                                        "Timeout no teste de concorrencia");
                            }

                        } catch (InterruptedException error) {

                            Thread.currentThread().interrupt();

                            throw new IOException(error);
                        }
                    }

                    @Override
                    boolean publicarPosse(
                            String topic,
                            String mensagem,
                            String replicaId,
                            long sessionId)
                            throws IOException {

                        ultimaPublicacao = mensagem;

                        if (responderAntesDeFalhar) {

                            String[] campos =
                                    mensagem.split(";", -1);

                            try {

                                receberPosse(
                                        replicaId,
                                        sessionId,
                                        "POSSE;" + replicaId
                                                + ";" + campos[1]
                                                + ";" + hashEsperado(
                                                mensagem));

                            } catch (Exception error) {

                                throw new IOException(error);
                            }

                            return false;
                        }

                        if (falharPublicacao) {
                            return false;
                        }

                        return super.publicarPosse(
                                topic,
                                mensagem,
                                replicaId,
                                sessionId);
                    }
                };

                replica = new StoreReplica(
                        port,
                        "r1",
                        leader.gerarTokenReplica());

                assertTrue(replica.connectBlocking(
                        3, TimeUnit.SECONDS));

                assertTrue(replica.authenticated.await(
                        5, TimeUnit.SECONDS));

                aguardarProcessamento(
                        replica, eventos, -100);

            } catch (Exception | Error error) {

                try {

                    close();

                } catch (Exception limpeza) {

                    error.addSuppressed(limpeza);
                }

                throw error;
            }
        }


        // CALCULAR INDEPENDENTEMENTE O HASH ESPERADO

        String hashEsperado(String desafio)
                throws Exception {

            String[] campos =
                    desafio.split(";", -1);

            int inicio =
                    Integer.parseInt(campos[3]);

            int comprimento =
                    Integer.parseInt(campos[4]);

            byte[] nonce = Base64.getDecoder()
                    .decode(campos[5]);

            byte[] intervalo = Arrays.copyOfRange(
                    selado.ciphertext(),
                    inicio,
                    inicio + comprimento);

            MessageDigest digest =
                    MessageDigest.getInstance("SHA-256");

            digest.update(nonce);
            digest.update(intervalo);

            return HexFormat.of()
                    .formatHex(digest.digest());
        }


        // PEDIR DESAFIO AO LIDER

        String pedir() throws Exception {

            String pedido = leader.pedirPosse(
                    selado.id(), "r1").orElseThrow();

            String desafio = replica.pedidosPosse.poll(
                    3, TimeUnit.SECONDS);

            assertNotNull(desafio);

            assertTrue(desafio.startsWith(
                    "POSSE?;" + pedido + ";"
                            + selado.id() + ";"));

            assertNull(replica.error.get());

            return desafio;
        }


        // ENVIAR RESPOSTA POSSE

        void responder(
                String desafio,
                boolean correta,
                long marcador) throws Exception {

            String pedido =
                    desafio.split(";", -1)[1];

            String hash = hashEsperado(desafio);

            if (!correta) {

                hash = (hash.startsWith("a") ? "b" : "a")
                        + hash.substring(1);
            }

            replica.send(
                    "PUB;tpf-lider;POSSE;r1;"
                            + pedido + ";" + hash);

            aguardarProcessamento(
                    replica, eventos, marcador);

            assertNull(replica.error.get());
        }


        // CONFIRMAR EXISTENCIA DA COPIA

        boolean temCopia() {

            return catalogo.get(selado.id())
                    .replicas().contains("r1");
        }


        // CONTAR EVENTOS

        long contar(String tipo) throws IOException {

            return Files.readAllLines(eventos)
                    .stream()
                    .filter(linha ->
                            linha.contains(";" + tipo + ";"))
                    .count();
        }


        // SIMULAR TIMEOUT

        void expirar(String desafio)
                throws IOException {

            String pedido =
                    desafio.split(";", -1)[1];

            leader.tratarTimeoutPosse(
                    pedido,
                    System.nanoTime()
                            + TimeUnit.DAYS.toNanos(1));
        }


        // LIMPEZA DO CENARIO

        @Override
        public void close() throws Exception {

            try {

                if (replica != null && replica.isOpen()) {
                    replica.closeBlocking();
                }

            } finally {

                try {

                    if (leader != null) {
                        leader.close();
                    }

                } finally {

                    restore("tpf.porto", oldPort);

                    restore("tpf.ackTimeoutMs", oldAck);
                }
            }
        }
    }


    // REPARACAO ISOLADA (sem scheduler de reconciliacao)
    private final class CenarioReparacao implements AutoCloseable {
        final String[] props = {"tpf.porto", "tpf.ackTimeoutMs", "tpf.r", "tpf.margemBytes",
                "tpf.suspeitaMs", "tpf.mortaMs"};
        final String[] anteriores = new String[props.length];
        final Path eventos = temporary.resolve("eventos-lider.txt");
        final List<StoreReplica> ligacoes = new ArrayList<>();
        ChunkCatalog catalogo;
        ChunkCrypto.Sealed selado;
        LeaderBot leader;
        int port;
        final boolean falharPublicacaoFetch;
        volatile boolean falharDelete;
        volatile boolean encaminharAntesDeFalharDelete;
        volatile CountDownLatch storePreparado;
        volatile CountDownLatch continuarStore;
        volatile boolean falharPersistenciaCatalogo;
        volatile boolean falharManifestoR2;
        volatile CountDownLatch manifestoPreparado;
        volatile CountDownLatch continuarManifesto;
        volatile String candidatoAPausar;
        volatile CountDownLatch candidatoExaminado;
        volatile CountDownLatch continuarCandidato;
        long proximoLsn = 11;
        final java.util.Map<String, Long> rttTeste = new java.util.concurrent.ConcurrentHashMap<>();

        volatile CountDownLatch dataValidaValidada;
        volatile CountDownLatch libertarDataValida;
        volatile CountDownLatch dataCorrompidaValidada;
        volatile CountDownLatch libertarDataCorrompida;
        CenarioReparacao(boolean local) throws Exception {
            this(local, 2, false);
        }
        CenarioReparacao(boolean local, int fator, boolean falharPublicacaoFetch) throws Exception {
            this(local, fator, falharPublicacaoFetch, 800);
        }
        CenarioReparacao(boolean local, int fator, boolean falharPublicacaoFetch, long ackMs) throws Exception {
            this.falharPublicacaoFetch = falharPublicacaoFetch;
            for (int i = 0; i < props.length; i++) anteriores[i] = System.getProperty(props[i]);
            try {
                port = portaLivre();
                String[] valores = {Integer.toString(port), Long.toString(ackMs), Integer.toString(fator), "0", "60000", "120000"};
                for (int i = 0; i < props.length; i++) System.setProperty(props[i], valores[i]);
                ChunkCrypto crypto = new ChunkCrypto(ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key")));
                selado = crypto.seal(new byte[4096]);
                catalogo = new ChunkCatalog(temporary, (origem, destino) -> {
                    if (falharPersistenciaCatalogo) throw new AtomicMoveNotSupportedException(
                            origem.toString(), destino.toString(), "falha de catalogo simulada");
                    Files.move(origem, destino, java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                            java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                });
                catalogo.add(selado.id(), 1, 10, selado.ciphertext().length);
                catalogo.ack(selado.id(), "r1", 1);
                DesafiosPosse desafios = new DesafiosPosse(temporary);
                desafios.gerar(selado);
                Path pasta = temporary.resolve("selados");
                Files.createDirectories(pasta);
                if (local) selado.gravar(pasta);
                leader = new LeaderBot(temporary, 1, 64, 60_000, desafios, catalogo) {
                    @Override
                    java.util.OptionalLong rttReplica(String id, long sessao) {
                        Long rtt = rttTeste.get(id);
                        return rtt == null ? java.util.OptionalLong.empty() : java.util.OptionalLong.of(rtt);
                    }

                    @Override
                    void antesTentarReparacao(String chunkId) throws InterruptedException {
                        if (chunkId.equals(candidatoAPausar)) {
                            candidatoExaminado.countDown();
                            if (!continuarCandidato.await(5, TimeUnit.SECONDS))
                                throw new IllegalStateException("gate candidato expirou");
                        }
                    }

                    @Override
                    boolean publicarReplica(String topic, String payload, String replicaId, long sessionId) {
                        if (payload.startsWith("MANIFESTO;")) {
                            if (replicaId.equals("r2") && falharManifestoR2) return false;
                            if (replicaId.equals("r1") && manifestoPreparado != null) {
                                manifestoPreparado.countDown();
                                try {
                                    if (!continuarManifesto.await(5, TimeUnit.SECONDS))
                                        throw new IllegalStateException("gate MANIFESTO expirou");
                                } catch (InterruptedException error) {
                                    Thread.currentThread().interrupt();
                                    throw new IllegalStateException(error);
                                }
                            }
                        }
                        if (CenarioReparacao.this.falharPublicacaoFetch
                                && payload.startsWith("FETCH;")) return false;
                        if (payload.startsWith("DELETE;") && falharDelete) {
                            if (encaminharAntesDeFalharDelete)
                                super.publicarReplica(topic, payload, replicaId, sessionId);
                            return false;
                        }
                        if (payload.startsWith("STORE;") && storePreparado != null) {
                            storePreparado.countDown();
                            try {
                                if (!continuarStore.await(5, TimeUnit.SECONDS))
                                    throw new IllegalStateException("gate STORE expirou");
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(error);
                            }
                        }
                        return super.publicarReplica(topic, payload, replicaId, sessionId);
                    }

                    @Override
                    boolean validarDadosRemotos(
                            String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
                        boolean validos = super.validarDadosRemotos(
                                chunkId, versaoChave, salt, nonce, dados);
                        CountDownLatch pronto = validos
                                ? CenarioReparacao.this.dataValidaValidada
                                : CenarioReparacao.this.dataCorrompidaValidada;
                        CountDownLatch continuar = validos
                                ? CenarioReparacao.this.libertarDataValida
                                : CenarioReparacao.this.libertarDataCorrompida;
                        if (pronto != null && continuar != null) {
                            pronto.countDown();
                            try {
                                if (!continuar.await(5, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("Timeout no gate de DATA");
                                }
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(error);
                            }
                        }
                        return validos;
                    }
                };
            } catch (Exception | Error error) {
                try { close(); } catch (Exception e) { error.addSuppressed(e); }
                throw error;
            }
        }
        String adicionarChunk(boolean local, String... copias) throws Exception {
            ChunkCrypto crypto = new ChunkCrypto(ChunkCrypto.carregarOuGerarMasterKey(
                    temporary.resolve("master.key")));
            ChunkCrypto.Sealed novo = crypto.seal(new byte[4096]);
            long lsn = proximoLsn++;
            catalogo.add(novo.id(), lsn, lsn, novo.ciphertext().length);
            for (String id : copias) catalogo.ack(novo.id(), id, 1);
            if (local) novo.gravar(temporary.resolve("selados"));
            return novo.id();
        }
        StoreReplica ligar(String id) throws Exception {
            StoreReplica r = new StoreReplica(port, id, leader.gerarTokenReplica());
            ligacoes.add(r);
            assertTrue(r.connectBlocking(3, TimeUnit.SECONDS));
            assertTrue(r.authenticated.await(5, TimeUnit.SECONDS));
            aguardarProcessamento(r, eventos, -200);
            return r;
        }
        StoreReplica copia(String id, long usados, long marcador) throws Exception {
            StoreReplica r = ligar(id);
            r.send("PUB;tpf-lider;HB;" + id + ";1;1000000;" + usados + ";1;0");
            aguardarProcessamento(r, eventos, marcador);
            catalogo.adicionarReplica(selado.id(), id);
            r.chunksFisicos.add(selado.id());
            return r;
        }
        boolean tem(String id) { return catalogo.get(selado.id()).replicas().contains(id); }
        long contar(String tipo) throws IOException {
            return Files.readAllLines(eventos).stream().filter(l -> l.contains(";" + tipo + ";")).count();
        }
        boolean temEvento(String tipo, String detalhe) throws IOException {
            return Files.readAllLines(eventos).stream()
                    .anyMatch(l -> l.contains(";" + tipo + ";" + detalhe));
        }
        @Override public void close() throws Exception {
            try {
                for (StoreReplica r : ligacoes) if (r.isOpen()) r.closeBlocking();
            } finally {
                try { if (leader != null) leader.close(); }
                finally { for (int i = 0; i < props.length; i++) restore(props[i], anteriores[i]); }
            }
        }
    }

    @Test
    void reparacaoComFonteLocal() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            StoreReplica origem = c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            assertEquals(1, c.leader.repararRonda());
            assertTrue(c.tem("r2"));
            assertEquals(1, destino.stores);
            assertTrue(origem.pedidosFetch.isEmpty());
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertTrue(c.temEvento("REPARACAO", c.selado.id() + ";selados;r2"));
            List<String> linhas = Files.readAllLines(c.eventos);
            String inicio = linhas.stream().filter(l -> l.contains(";REPARACAO_INICIO;"))
                    .findFirst().orElseThrow();
            String[] camposInicio = inicio.split(";", 4);
            String pedido = camposInicio[2];
            assertTrue(linhas.stream().anyMatch(l -> l.contains(";REPARACAO_STORE;"
                    + pedido + ";" + c.selado.id() + ";selados;r2")));
            assertTrue(linhas.stream().anyMatch(l -> l.contains(";REPARACAO_ACK;"
                    + pedido + ";" + c.selado.id() + ";r2")));
            assertTrue(linhas.stream().anyMatch(l -> l.contains(";REPARACAO_FIM;"
                    + pedido + ";" + c.selado.id() + ";COMPLETA")));
            int inicioIndex = linhas.indexOf(inicio);
            int storeIndex = indexOfEvento(linhas, "REPARACAO_STORE", pedido);
            int ackIndex = indexOfEvento(linhas, "REPARACAO_ACK", pedido);
            int fimIndex = indexOfEvento(linhas, "REPARACAO_FIM", pedido);
            assertTrue(inicioIndex < storeIndex && storeIndex < ackIndex && ackIndex < fimIndex);
            assertNull(destino.error.get());
        }
    }

    private static int indexOfEvento(List<String> linhas, String tipo, String pedido) {
        for (int i = 0; i < linhas.size(); i++) {
            if (linhas.get(i).contains(";" + tipo + ";" + pedido + ";")) return i;
        }
        return -1;
    }

    @Test
    void replicaMortaRegistaSnapshotDasAssociacoesDoCatalogo() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            StoreReplica replica = c.copia("r1", 0, -303);
            replica.closeBlocking();
            c.leader.monitorizarReplicas(System.currentTimeMillis() + Settings.load().mortaMs() + 1);
            assertTrue(c.temEvento("REPLICA_MORTA", "r1;" + c.selado.id()));
        }
    }

    // SUBREPLICADO e a deteccao inicial, nao o resultado final da ronda.
    @Test
    void subreplicadoUmaVezAntesDeReparacaoCompleta() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 3000)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            assertEquals(1, c.leader.repararRonda(1));
            assertEquals(java.util.Set.of("r1", "r2"),
                    c.catalogo.get(c.selado.id()).replicas());
            assertEquals(1, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertNull(destino.error.get());
            assertEquals(1, c.contar("SUBREPLICADO"));
            assertEquals(1, c.contar("REPARACAO"));
            assertEquals(List.of(
                            "SUBREPLICADO;" + c.selado.id() + " 1/2",
                            "REPARACAO;" + c.selado.id() + ";selados;r2"),
                    eventosSubreplicacao(c.eventos));
        }
    }

    @Test
    void subreplicadoUmaVezMesmoComReparacaoParcial() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 3, false, 3000)) {
            c.ligar("r1");
            // So existe um destino elegivel, apesar de faltarem duas copias.
            StoreReplica destino = c.ligar("r2");
            assertEquals(1, c.leader.repararRonda(1));
            assertEquals(java.util.Set.of("r1", "r2"),
                    c.catalogo.get(c.selado.id()).replicas());
            assertEquals(1, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertNull(destino.error.get());
            assertEquals(1, c.contar("SUBREPLICADO"));
            assertEquals(1, c.contar("REPARACAO"));
            assertEquals(1, c.contar("REPARACAO_SEM_DESTINO"));
            assertEquals(1, c.contar("REPARACAO_FIM"));
            assertTrue(Files.readAllLines(c.eventos).stream()
                    .anyMatch(linha -> linha.contains(";REPARACAO_FIM;")
                            && linha.endsWith(";" + c.selado.id() + ";PARCIAL")));
            assertEquals(List.of(
                            "SUBREPLICADO;" + c.selado.id() + " 1/3",
                            "REPARACAO;" + c.selado.id() + ";selados;r2"),
                    eventosSubreplicacao(c.eventos));
        }
    }

    private static List<String> eventosSubreplicacao(Path eventos) throws IOException {
        return Files.readAllLines(eventos).stream()
                .map(linha -> linha.substring(linha.indexOf(';') + 1))
                .filter(linha -> linha.startsWith("SUBREPLICADO;")
                        || linha.startsWith("REPARACAO;"))
                .toList();
    }

    @Test
    void reparacaoComFonteRemota() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origem = c.ligar("r1");
            origem.fonteFetch = c.selado;
            StoreReplica destino = c.ligar("r2");
            assertEquals(1, c.leader.repararRonda());
            assertNotNull(origem.pedidosFetch.poll());
            assertEquals(1, c.contar("DATA_OK"));
            assertTrue(c.tem("r2"));
            assertEquals(1, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertTrue(c.temEvento("REPARACAO", c.selado.id() + ";r1;r2"));
            assertNull(origem.error.get());
            assertNull(destino.error.get());
        }
    }

    @Test
    void reparacaoSemDestinoElegivel() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            StoreReplica origem = c.ligar("r1");
            assertEquals(0, c.leader.repararRonda());
            assertTrue(c.tem("r1"));
            assertEquals(0, origem.stores);
            assertEquals(0, c.leader.reservaAtual("r1"));
            assertEquals(1, c.contar("REPARACAO_SEM_DESTINO"));
            assertTrue(c.temEvento("SUBREPLICADO", c.selado.id() + " 1/2"));
            assertTrue(Files.readAllLines(c.eventos).stream()
                    .anyMatch(linha -> linha.contains(";REPARACAO_FIM;")
                            && linha.endsWith(";" + c.selado.id() + ";FALHADA")));
        }
    }

    @Test
    void reparacaoRejeitaDataCorrompido() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origem = c.ligar("r1");
            origem.fonteFetch = c.selado;
            origem.corromperFetch = true;
            StoreReplica destino = c.ligar("r2");
            assertEquals(0, c.leader.repararRonda());
            assertFalse(c.tem("r1"));
            assertFalse(c.tem("r2"));
            assertEquals(0, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertEquals(1, c.contar("DATA_CORROMPIDO"));
            assertEquals(1, c.contar("REPARACAO_SEM_FONTE"));
            // O evento descreve a fotografia inicial; a corrupcao removeu a copia depois.
            assertEquals(1, c.contar("SUBREPLICADO"));
            assertTrue(c.temEvento("SUBREPLICADO", c.selado.id() + " 1/2"));
            assertFalse(c.temEvento("SUBREPLICADO", c.selado.id() + " 0/2"));
            assertTrue(c.catalogo.get(c.selado.id()).replicas().isEmpty());
            assertTrue(Files.readAllLines(c.eventos).stream()
                    .anyMatch(linha -> linha.contains(";REPARACAO_FIM;")
                            && linha.endsWith(";" + c.selado.id() + ";FALHADA")));
            assertNull(origem.error.get());
        }
    }

    @Test
    void reparacaoTimeoutLibertaReservaERejeitaAckTardio() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            destino.responderStore = false;
            assertEquals(0, c.leader.repararRonda());
            assertEquals(1, destino.stores);
            assertFalse(c.tem("r2"));
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertEquals(1, c.contar("REPARACAO_TIMEOUT"));
            assertTrue(c.temEvento("SUBREPLICADO", c.selado.id() + " 1/2"));
            destino.send("PUB;tpf-lider;ACK;r2;" + c.selado.id() + ";" + c.selado.id());
            aguardarProcessamento(destino, c.eventos, -201);
            assertFalse(c.tem("r2"));
            assertEquals(0, c.leader.repararRonda());
            assertEquals(1, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
        }
    }

    @Test
    void reparacaoNaoUsaFonteSuspeita() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origemSuspeita = c.ligar("r1");
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70_000);
            StoreReplica destino = c.ligar("r2");

            assertEquals(0, c.leader.repararRonda());
            assertTrue(origemSuspeita.pedidosFetch.isEmpty());
            assertEquals(0, destino.stores);
            assertTrue(c.tem("r1"));
            assertTrue(c.temEvento("SUBREPLICADO", c.selado.id() + " 1/2"));
        }
    }

    @Test
    void reparacaoPrefereFonteVivaAReplicaSuspeita() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 3, false)) {
            StoreReplica origemSuspeita = c.ligar("r1");
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70_000);
            StoreReplica origemViva = c.ligar("r3");
            origemViva.fonteFetch = c.selado;
            c.catalogo.ack(c.selado.id(), "r3", 1);
            StoreReplica destino = c.ligar("r2");

            assertEquals(1, c.leader.repararRonda());
            assertTrue(origemSuspeita.pedidosFetch.isEmpty());
            assertNotNull(origemViva.pedidosFetch.poll());
            assertEquals(1, destino.stores);
            assertTrue(c.temEvento("REPARACAO", c.selado.id() + ";r3;r2"));
            assertNull(origemViva.error.get());
            assertNull(destino.error.get());
        }
    }

    @Test
    void timeoutFetchNaoEnviaStoreNemDeixaPedidoOuReserva() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origem = c.ligar("r1");
            StoreReplica destino = c.ligar("r2");

            assertEquals(0, c.leader.repararRonda());
            assertNotNull(origem.pedidosFetch.poll());
            assertEquals(0, destino.stores);
            assertEquals(0, c.leader.pedidosFetchPendentes());
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertTrue(c.tem("r1"));
            assertEquals(1, c.contar("FETCH_TIMEOUT"));
        }
    }

    @Test
    void falhaPublicacaoFetchLimpaPedidoSemAlterarCatalogo() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 2, true)) {
            StoreReplica origem = c.ligar("r1");
            StoreReplica destino = c.ligar("r2");

            assertEquals(0, c.leader.repararRonda());
            assertTrue(origem.pedidosFetch.isEmpty());
            assertEquals(0, destino.stores);
            assertEquals(0, c.leader.pedidosFetchPendentes());
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertTrue(c.tem("r1"));
            assertEquals(1, c.contar("FETCH_ERRO"));
        }
    }

    @Test
    void respostasDataConcorrentesConcluemPedidoUmaVez() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origem = c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            c.dataValidaValidada = new CountDownLatch(1);
            c.libertarDataValida = new CountDownLatch(1);
            c.dataCorrompidaValidada = new CountDownLatch(1);
            c.libertarDataCorrompida = new CountDownLatch(1);

            ExecutorService executor = Executors.newFixedThreadPool(3);
            try {
                Future<Integer> ronda =
                        executor.submit(() -> { return c.leader.repararRonda(); });
                String fetch = origem.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                String pedido = fetch.split(";", -1)[1];
                long sessionId = c.leader.sessaoReplicaParaTeste("r1");
                assertTrue(sessionId > 0);

                String dataValida = Wire.encodeData(new Wire.DataMessage(
                        "r1", pedido, c.selado.id(), c.selado.keyVersion(),
                        c.selado.salt(), c.selado.nonce(), c.selado.ciphertext()));
                byte[] corrompidos = c.selado.ciphertext().clone();
                corrompidos[0] ^= 1;
                String dataCorrompida = Wire.encodeData(new Wire.DataMessage(
                        "r1", pedido, c.selado.id(), c.selado.keyVersion(),
                        c.selado.salt(), c.selado.nonce(), corrompidos));

                Future<?> respostaValida = executor.submit(() -> {
                    c.leader.receberData("r1", sessionId, dataValida);
                    return null;
                });
                assertTrue(c.dataValidaValidada.await(3, TimeUnit.SECONDS));
                Future<?> respostaCorrompida = executor.submit(() -> {
                    c.leader.receberData("r1", sessionId, dataCorrompida);
                    return null;
                });
                assertTrue(c.dataCorrompidaValidada.await(3, TimeUnit.SECONDS));

                c.libertarDataValida.countDown();
                assertEquals(1, ronda.get(4, TimeUnit.SECONDS));
                c.libertarDataCorrompida.countDown();
                respostaValida.get(3, TimeUnit.SECONDS);
                respostaCorrompida.get(3, TimeUnit.SECONDS);

                assertTrue(c.tem("r1"));
                assertTrue(c.tem("r2"));
                assertEquals(1, c.contar("DATA_OK"));
                assertEquals(0, c.contar("DATA_CORROMPIDO"));
                assertEquals(1, destino.stores);
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void dataValidadoComGeracaoAntigaNaoIniciaReparacao() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            StoreReplica origem = c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            c.dataValidaValidada = new CountDownLatch(1);
            c.libertarDataValida = new CountDownLatch(1);

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<Integer> ronda =
                        executor.submit(() -> { return c.leader.repararRonda(); });
                String fetch = origem.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                String pedido = fetch.split(";", -1)[1];
                long sessionId = c.leader.sessaoReplicaParaTeste("r1");
                String dataValida = Wire.encodeData(new Wire.DataMessage(
                        "r1", pedido, c.selado.id(), c.selado.keyVersion(),
                        c.selado.salt(), c.selado.nonce(), c.selado.ciphertext()));

                Future<?> resposta = executor.submit(() -> {
                    c.leader.receberData("r1", sessionId, dataValida);
                    return null;
                });
                assertTrue(c.dataValidaValidada.await(3, TimeUnit.SECONDS));

                c.catalogo.ack(c.selado.id(), "r1", 1);
                c.libertarDataValida.countDown();
                assertEquals(0, ronda.get(4, TimeUnit.SECONDS));
                resposta.get(3, TimeUnit.SECONDS);

                assertTrue(c.tem("r1"));
                assertFalse(c.tem("r2"));
                assertEquals(0, destino.stores);
                assertEquals(0, c.leader.pedidosFetchPendentes());
                assertEquals(1, c.contar("DATA_DESATUALIZADO"));
                assertEquals(0, c.contar("DATA_OK"));
            } finally {
                executor.shutdownNow();
            }
        }
    }

    // Orcamento da reparacao: os valores contam chunks, nao mensagens STORE.
    @Test
    void rondaLimitaChunksEContinuaNaRondaSeguinte() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 3000)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            List<String> ids = new ArrayList<>();
            ids.add(c.selado.id());
            for (int i = 0; i < 4; i++) ids.add(c.adicionarChunk(true, "r1"));
            ids.sort(String::compareTo);
            assertEquals(2, c.leader.repararRonda(2));
            for (int i = 0; i < ids.size(); i++) {
                assertEquals(i < 2, c.catalogo.get(ids.get(i)).replicas().contains("r2"));
            }
            assertEquals(2, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
            assertEquals(3, c.leader.repararRonda(3));
            assertEquals(5, destino.stores);
            assertTrue(ids.stream().allMatch(id -> c.catalogo.get(id).replicas().size() == 2));
            assertNull(destino.error.get());
        }
    }

    @Test
    void rondaPriorizaMenosCopiasEMultiplosStoresContamUmChunk() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 3, false, 3000)) {
            c.ligar("r1");
            c.ligar("r2");
            c.ligar("r3");
            // O primeiro chunk do catalogo ja tem duas copias; o segundo so uma.
            c.catalogo.ack(c.selado.id(), "r2", 1);
            String prioritario = c.adicionarChunk(true, "r1");
            assertEquals(2, c.leader.repararRonda(1));
            assertEquals(java.util.Set.of("r1", "r2", "r3"),
                    c.catalogo.get(prioritario).replicas());
            assertEquals(java.util.Set.of("r1", "r2"), c.catalogo.get(c.selado.id()).replicas());
            assertEquals(2, c.contar("REPARACAO"));
            for (StoreReplica r : c.ligacoes) {
                assertEquals(0, c.leader.reservaAtual(r.id));
                assertNull(r.error.get());
            }
        }
    }

    @Test
    void rondaFalhaSemFonteConsomeOrcamento() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false, 3000)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            String semFonte = c.adicionarChunk(false);
            assertEquals(0, c.leader.repararRonda(2));
            assertTrue(c.temEvento("REPARACAO_SEM_FONTE", semFonte));
            assertTrue(c.catalogo.get(semFonte).replicas().isEmpty());
            assertFalse(c.tem("r2"));
            assertEquals(0, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
        }
    }

    @Test
    void rondaNaoGastaOrcamentoComCandidatoEntretantoReparado() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 3000)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            String prioritario = c.adicionarChunk(true);
            c.candidatoAPausar = prioritario;
            c.candidatoExaminado = new CountDownLatch(1);
            c.continuarCandidato = new CountDownLatch(1);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Integer> ronda = executor.submit(() -> c.leader.repararRonda(1));
                assertTrue(c.candidatoExaminado.await(3, TimeUnit.SECONDS));
                // Simular o efeito persistente de dois ACK concorrentes antes da reclamacao.
                synchronized (c.leader) {
                    c.catalogo.ack(prioritario, "r1", 1);
                    c.catalogo.ack(prioritario, "r2", 1);
                }
                c.continuarCandidato.countDown();
                assertEquals(1, ronda.get(5, TimeUnit.SECONDS).intValue());
                assertEquals(1, destino.stores);
                assertTrue(c.tem("r2"));
                assertEquals(java.util.Set.of("r1", "r2"), c.catalogo.get(prioritario).replicas());
                assertTrue(c.temEvento("REPARACAO", c.selado.id() + ";selados;r2"));
                assertFalse(c.temEvento("REPARACAO", prioritario + ";"));
                assertEquals(0, c.leader.reservaAtual("r2"));
                assertNull(destino.error.get());
            } finally {
                c.continuarCandidato.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void rondaNaoGastaOrcamentoComChunkJaEmReplicacao() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 3, false, 15000)) {
            StoreReplica origem = c.ligar("r1");
            c.ligar("r2");
            StoreReplica destino = c.ligar("r3");
            // O chunk remoto tem uma copia; o local tem duas.
            String local = c.adicionarChunk(true, "r1", "r2");
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Integer> primeira = executor.submit(() -> c.leader.repararRonda(1));
                String fetch = origem.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                assertTrue(fetch.endsWith(";" + c.selado.id()));
                // A primeira operacao ja reclamou o chunk e aguarda DATA.
                assertEquals(1, c.leader.pedidosFetchPendentes());
                // A segunda ronda tem um orcamento proprio: deve saltar o ocupado.
                assertEquals(1, c.leader.repararRonda(1));
                assertTrue(c.catalogo.get(local).replicas().contains("r3"));
                assertEquals(1, destino.stores);
                assertEquals(1, c.catalogo.get(c.selado.id()).replicas().size());
                assertTrue(origem.pedidosFetch.isEmpty());
                String pedido = fetch.split(";", -1)[1];
                origem.send("PUB;tpf-lider;" + Wire.encodeData(new Wire.DataMessage(
                        "r1", pedido, c.selado.id(), c.selado.keyVersion(),
                        c.selado.salt(), c.selado.nonce(), c.selado.ciphertext())));
                assertEquals(2, primeira.get(5, TimeUnit.SECONDS).intValue());
                assertEquals(3, c.catalogo.get(c.selado.id()).replicas().size());
                assertEquals(0, c.leader.pedidosFetchPendentes());
                for (StoreReplica r : c.ligacoes) {
                    assertEquals(0, c.leader.reservaAtual(r.id));
                    assertNull(r.error.get());
                }
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void rondaOrcamentoZeroNaoEnviaStore() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            c.ligar("r1");
            StoreReplica destino = c.ligar("r2");
            assertEquals(0, c.leader.repararRonda(0));
            assertEquals(1, c.contar("SUBREPLICADO"));
            assertTrue(c.temEvento("SUBREPLICADO", c.selado.id() + " 1/2"));
            assertThrows(IllegalArgumentException.class, () -> c.leader.repararRonda(-1));
            assertFalse(c.tem("r2"));
            assertEquals(0, destino.stores);
            assertEquals(0, c.leader.reservaAtual("r2"));
        }
    }

    // EXCESSO: testes de integracao da ronda isolada.
    @Test
    void excessoRemoveMenorEspacoLivreAteR() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -301);
            StoreReplica r2 = c.copia("r2", 800000, -302);
            StoreReplica r3 = c.copia("r3", 100000, -303);
            StoreReplica r4 = c.copia("r4", 200000, -304);
            String chunk = c.selado.id();
            assertEquals(2, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + chunk, r1.deletes.poll(3, TimeUnit.SECONDS));
            assertEquals("DELETE;" + chunk, r2.deletes.poll(3, TimeUnit.SECONDS));
            assertEquals(java.util.Set.of("r3", "r4"), c.catalogo.get(chunk).replicas());
            assertEquals(0, c.leader.removerExcedentesRonda());
            assertTrue(r3.deletes.isEmpty());
            assertTrue(r4.deletes.isEmpty());
            assertFalse(r1.chunksFisicos.contains(chunk));
            assertFalse(r2.chunksFisicos.contains(chunk));
            assertEquals(2, c.contar("REMOVIDO"));
            for (StoreReplica r : c.ligacoes) assertEquals(0, c.leader.reservaAtual(r.id));
            assertEquals(java.util.Set.of("r3", "r4"), new ChunkCatalog(temporary).get(chunk).replicas());
        }
    }

    @Test
    void excessoSuspeitaComMenosEspacoTemPrioridade() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -311);
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70000);
            StoreReplica r2 = c.copia("r2", 200000, -312);
            StoreReplica r3 = c.copia("r3", 100000, -313);
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + c.selado.id(), r1.deletes.poll(3, TimeUnit.SECONDS));
            assertTrue(r2.deletes.isEmpty());
            assertTrue(r3.deletes.isEmpty());
            assertTrue(c.tem("r2"));
            assertTrue(c.tem("r3"));
        }
    }

    @Test
    void excessoSemSessaoNaoApagaNemSaltaOrdem() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -321);
            StoreReplica r2 = c.copia("r2", 100000, -322);
            r1.closeBlocking();
            long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (c.leader.sessaoReplicaParaTeste("r1") > 0 && System.nanoTime() < limite)
                Thread.sleep(10);
            assertTrue(c.leader.sessaoReplicaParaTeste("r1") <= 0);
            assertEquals(0, c.leader.removerExcedentesRonda());
            assertTrue(c.tem("r1"));
            assertTrue(c.tem("r2"));
            assertTrue(r2.deletes.isEmpty());
            assertEquals(0, c.contar("REMOVIDO"));
        }
    }

    @Test
    void excessoFalhaPersistenciaNaoPublicaDelete() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -331);
            c.copia("r2", 100000, -332);
            Path ficheiro = temporary.resolve("catalogo.txt");
            byte[] antes = Files.readAllBytes(ficheiro);
            c.falharPersistenciaCatalogo = true;
            assertThrows(IOException.class, () -> c.leader.removerExcedentesRonda());
            assertArrayEquals(antes, Files.readAllBytes(ficheiro));
            assertTrue(c.tem("r1"));
            assertTrue(c.tem("r2"));
            assertNull(r1.deletes.poll(200, TimeUnit.MILLISECONDS));
            assertTrue(r1.chunksFisicos.contains(c.selado.id()));
            assertEquals(0, c.leader.reservaAtual("r1"));
            assertEquals(0, c.contar("REMOVIDO"));
        }
    }

    @Test
    void excessoFalhaPublicacaoSemEnvioMantemCerca() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -341);
            c.copia("r2", 100000, -342);
            c.falharDelete = true;
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertFalse(c.tem("r1"));
            assertTrue(c.tem("r2"));
            assertTrue(r1.chunksFisicos.contains(c.selado.id()));
            assertNull(r1.deletes.poll(200, TimeUnit.MILLISECONDS));
            assertEquals(1, c.contar("EXCESSO_ERRO"));
            assertEquals(0, c.contar("REMOVIDO"));
            assertEquals(0, c.leader.reservaAtual("r1"));
            String pedido = c.leader.pedirInventarios();
            assertEquals("INVENTARIO?;" + pedido, r1.pedidosInventario.poll(3, TimeUnit.SECONDS));
            r1.send("PUB;tpf-lider;INVENTARIO;r1;" + pedido + ";1;" + c.selado.id());
            aguardarProcessamento(r1, c.eventos, -343);
            assertTrue(c.tem("r1")); // inventario posterior, mesma sessao, confirma a copia
        }
    }

    @Test
    void excessoFalhaAmbiguaParaRondaERejeitaInventarioAntigo() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false)) {
            StoreReplica r1 = c.copia("r1", 900000, -351);
            StoreReplica r2 = c.copia("r2", 800000, -352);
            c.copia("r3", 100000, -353);
            String chunk = c.selado.id();
            String antigo = c.leader.pedirInventarios();
            assertEquals("INVENTARIO?;" + antigo, r1.pedidosInventario.poll(3, TimeUnit.SECONDS));
            c.falharDelete = true;
            c.encaminharAntesDeFalharDelete = true;
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + chunk, r1.deletes.poll(3, TimeUnit.SECONDS));
            assertFalse(r1.chunksFisicos.contains(chunk));
            assertFalse(c.tem("r1"));
            assertTrue(c.tem("r2"));
            assertEquals(0, c.leader.removerExcedentesRonda());
            assertTrue(r2.deletes.isEmpty());
            r1.send("PUB;tpf-lider;INVENTARIO;r1;" + antigo + ";1;" + chunk);
            aguardarProcessamento(r1, c.eventos, -354);
            assertFalse(c.tem("r1"));
            String fresco = c.leader.pedirInventarios();
            assertEquals("INVENTARIO?;" + fresco, r1.pedidosInventario.poll(3, TimeUnit.SECONDS));
            r1.send("PUB;tpf-lider;INVENTARIO;r1;" + fresco + ";0;");
            aguardarProcessamento(r1, c.eventos, -355);
            assertFalse(c.tem("r1"));
            c.falharDelete = false;
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + chunk, r2.deletes.poll(3, TimeUnit.SECONDS));
            assertTrue(c.tem("r3"));
            assertEquals(0, c.leader.reservaAtual("r1"));
        }
    }

    @Test
    void excessoNaoIntercalaComStorePendente() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 15000)) {
            c.copia("r1", 900000, -361);
            StoreReplica destino = c.ligar("r2");
            destino.responderStore = false;
            StoreReplica r3 = c.ligar("r3");
            StoreReplica r4 = c.ligar("r4");
            // r3 e r4 nao podem ser escolhidas como destinos de STORE.
            for (StoreReplica r : List.of(r3, r4)) {
                r.send("PUB;tpf-lider;HB;" + r.id + ";1;1000000;1000000;0;0");
                aguardarProcessamento(r, c.eventos, -362);
            }
            c.storePreparado = new CountDownLatch(1);
            c.continuarStore = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                Future<Integer> reparar = executor.submit(() -> { return c.leader.repararRonda(); });
                assertTrue(c.storePreparado.await(3, TimeUnit.SECONDS));
                // O STORE encontra-se dentro do monitor, ainda nao encaminhado.
                Future<Integer> excesso = executor.submit(c.leader::removerExcedentesRonda);
                assertEquals(0, excesso.get(3, TimeUnit.SECONDS));
                c.continuarStore.countDown();
                assertEquals(c.selado.id(), destino.storesRecebidos.poll(3, TimeUnit.SECONDS));
                // ACK ainda pendente; inventarios reais tornam o chunk excedentario.
                for (StoreReplica r : List.of(r3, r4)) {
                    r.chunksFisicos.add(c.selado.id());
                    r.send("PUB;tpf-lider;INVENTARIO;" + r.id + ";ESPONTANEO;1;" + c.selado.id());
                    aguardarProcessamento(r, c.eventos, -363);
                }
                assertEquals(3, c.catalogo.get(c.selado.id()).replicas().size());
                assertTrue(c.leader.reservaAtual("r2") > 0);
                assertEquals(0, c.leader.removerExcedentesRonda());
                assertTrue(r3.deletes.isEmpty());
                assertTrue(r4.deletes.isEmpty());
                destino.send("PUB;tpf-lider;ACK;r2;" + c.selado.id() + ";" + c.selado.id());
                assertEquals(1, reparar.get(3, TimeUnit.SECONDS));
                assertTrue(c.tem("r2"));
                assertEquals(0, c.leader.reservaAtual("r2"));
                assertEquals(4, c.catalogo.get(c.selado.id()).replicas().size());
                assertEquals(2, c.leader.removerExcedentesRonda());
                assertEquals("DELETE;" + c.selado.id(), r3.deletes.poll(3, TimeUnit.SECONDS));
                assertEquals("DELETE;" + c.selado.id(), r4.deletes.poll(3, TimeUnit.SECONDS));
                assertEquals(java.util.Set.of("r1", "r2"), c.catalogo.get(c.selado.id()).replicas());
            } finally {
                c.continuarStore.countDown();
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void excessoSessaoNovaNaoResolveDeleteAmbiguoAntigo() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false)) {
            StoreReplica antiga = c.copia("r1", 900000, -371);
            c.copia("r2", 200000, -372);
            c.copia("r3", 100000, -373);
            c.falharDelete = true;
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertFalse(c.tem("r1"));
            antiga.closeBlocking();
            StoreReplica nova = new StoreReplica(c.port, "r1", null, antiga.keys);
            c.ligacoes.add(nova);
            assertTrue(nova.connectBlocking(3, TimeUnit.SECONDS));
            assertTrue(nova.authenticated.await(5, TimeUnit.SECONDS));
            nova.chunksFisicos.add(c.selado.id());
            nova.send("PUB;tpf-lider;INVENTARIO;r1;ESPONTANEO;1;" + c.selado.id());
            aguardarProcessamento(nova, c.eventos, -374);
            assertFalse(c.tem("r1"));
            String pedido = c.leader.pedirInventarios();
            assertEquals("INVENTARIO?;" + pedido, nova.pedidosInventario.poll(3, TimeUnit.SECONDS));
            nova.send("PUB;tpf-lider;INVENTARIO;r1;" + pedido + ";1;" + c.selado.id());
            aguardarProcessamento(nova, c.eventos, -375);
            assertFalse(c.tem("r1"));
            assertEquals(0, c.leader.removerExcedentesRonda());
            assertEquals(0, c.leader.reservaAtual("r1"));
        }
    }

    // METODOS AUXILIARES

    private static int portaLivre() throws IOException {

        try (ServerSocket socket = new ServerSocket(0)) {

            return socket.getLocalPort();
        }
    }

    private static long contarRegressos(Path eventos)
            throws IOException {

        return Files.readAllLines(eventos)
                .stream()
                .filter(linha ->
                        linha.endsWith(";REGRESSO;r1"))
                .count();
    }

    private static void aguardarProcessamento(
            StoreReplica replica,
            Path eventos,
            long marcador) throws Exception {

        // Heartbeat invalido utilizado como marcador.

        replica.send(
                "PUB;tpf-lider;HB;" + replica.id + ";"
                        + marcador + ";1000000;0;0;0");

        long limite = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(3);

        while (System.nanoTime() < limite) {

            boolean encontrado =
                    Files.readAllLines(eventos)
                            .stream()
                            .anyMatch(linha ->
                                    linha.contains(
                                            ";HB_REJEITADO;" + replica.id + ";")
                                            && linha.endsWith(
                                            ";" + marcador));

            if (encontrado)
                return;

            Thread.sleep(10);
        }

        fail("Nao foi confirmado o processamento: "
                + marcador);
    }

    private static void restore(
            String key, String value) {

        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }


    @Test
    void manifestoDistribuiBytesValidosSoParaVivasEAlteracaoGeraNovaVersao() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            StoreReplica morta = c.ligar("r3");
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 130_000);
            StoreReplica suspeita = c.ligar("r2");
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70_000);
            StoreReplica viva = c.ligar("r1");
            long v = c.leader.publicarManifesto().orElseThrow();
            String payload = viva.manifestosRecebidos.poll(3, TimeUnit.SECONDS);
            assertNotNull(payload);
            Wire.ManifestoMessage m = Wire.decodeManifesto(payload);
            assertEquals(v, m.versao());
            assertEquals(m.chunkId(), ChunkCrypto.sha256Hex(m.dados()));
            assertArrayEquals(c.catalogo.paraManifesto(), c.leader.abrirManifesto(m));
            // Confirmar que nao houve encaminhamento para replicas nao VIVAS.
            assertNull(suspeita.manifestosRecebidos.poll(200, TimeUnit.MILLISECONDS));
            assertNull(morta.manifestosRecebidos.poll(200, TimeUnit.MILLISECONDS));
            assertTrue(c.leader.publicarManifesto().isEmpty());
            c.catalogo.add("f".repeat(64), 11, 12, 1024);
            long v2 = c.leader.publicarManifesto().orElseThrow();
            assertTrue(v2 > v);
            String segundo = viva.manifestosRecebidos.poll(3, TimeUnit.SECONDS);
            assertNotNull(segundo);
            assertArrayEquals(c.catalogo.paraManifesto(), c.leader.abrirManifesto(Wire.decodeManifesto(segundo)));
            assertNull(viva.error.get());
        }
    }

    @Test
    void manifestoFalhaParcialEAlteracaoConcorrentePublicaARevisaoMaisRecente() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            StoreReplica r1 = c.ligar("r1"), r2 = c.ligar("r2");
            byte[] anterior = c.catalogo.paraManifesto();
            c.falharManifestoR2 = true;
            c.manifestoPreparado = new CountDownLatch(1);
            c.continuarManifesto = new CountDownLatch(1);
            ExecutorService exec = Executors.newFixedThreadPool(3);
            try {
                Future<java.util.OptionalLong> primeira = exec.submit(c.leader::publicarManifesto);
                assertTrue(c.manifestoPreparado.await(3, TimeUnit.SECONDS));
                // Confirma que a publicacao bloqueada nao prende o monitor global.
                Future<?> alteracao = exec.submit(() -> {
                    synchronized (c.leader) {
                        c.catalogo.add("e".repeat(64), 11, 12, 1024);
                    }
                    return null;
                });
                alteracao.get(3, TimeUnit.SECONDS);
                byte[] atual = c.catalogo.paraManifesto();
                Future<java.util.OptionalLong> segunda = exec.submit(c.leader::publicarManifesto);
                c.continuarManifesto.countDown();
                long v1 = primeira.get(5, TimeUnit.SECONDS).orElseThrow();
                // A segunda chamada fica serializada, mas pode correr logo a seguir.
                long v2 = segunda.get(5, TimeUnit.SECONDS).orElseThrow();
                assertTrue(v2 > v1);
                String p1 = r1.manifestosRecebidos.poll(3, TimeUnit.SECONDS);
                String p2 = r1.manifestosRecebidos.poll(3, TimeUnit.SECONDS);
                assertNotNull(p1); assertNotNull(p2);
                assertEquals(v1, Wire.decodeManifesto(p1).versao());
                assertEquals(v2, Wire.decodeManifesto(p2).versao());
                assertArrayEquals(anterior, c.leader.abrirManifesto(Wire.decodeManifesto(p1)));
                assertArrayEquals(atual, c.leader.abrirManifesto(Wire.decodeManifesto(p2)));
                assertNull(r2.manifestosRecebidos.poll(200, TimeUnit.MILLISECONDS));
                c.falharManifestoR2 = false;
                long v3 = c.leader.publicarManifesto().orElseThrow();
                assertTrue(v3 > v2);
                String p3 = r2.manifestosRecebidos.poll(3, TimeUnit.SECONDS);
                assertNotNull(p3);
                assertEquals(v3, Wire.decodeManifesto(p3).versao());
                assertArrayEquals(atual, c.leader.abrirManifesto(Wire.decodeManifesto(p3)));
                assertTrue(c.leader.publicarManifesto().isEmpty());
                assertTrue(c.temEvento("MANIFESTO_ERRO", v1 + ";r2"));
                assertTrue(c.temEvento("MANIFESTO_ERRO", v2 + ";r2"));
            } finally {
                c.continuarManifesto.countDown();
                exec.shutdownNow();
                assertTrue(exec.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void manifestoSemDestinatariosNaoConsomeVersao() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true)) {
            assertTrue(c.leader.publicarManifesto().isEmpty());
            assertEquals(0, c.leader.versaoManifestoAtual());
            assertFalse(Files.exists(temporary.resolve("manifesto-versao.txt")));
        }
    }

    // Integracao das subetapas com o WebSocket e o catalogo reais.
    @Test
    void rondaDesafiaUmaCopiaEPublicaManifestoCondicional() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false, 15000)) {
            StoreReplica r1 = c.copia("r1", 1000, -501);
            ExecutorService e = Executors.newSingleThreadExecutor();
            try {
                for (int i = 0; i < 2; i++) {
                    Future<Boolean> ronda = e.submit(c.leader::rondaReconciliacao);
                    String desafio = r1.pedidosPosse.poll(3, TimeUnit.SECONDS);
                    assertNotNull(desafio);
                    assertTrue(r1.manifestosRecebidos.isEmpty());
                    String[] p = desafio.split(";", -1);
                    assertEquals(c.selado.id(), p[2]);
                    MessageDigest hash = MessageDigest.getInstance("SHA-256");
                    hash.update(Base64.getDecoder().decode(p[5]));
                    hash.update(c.selado.ciphertext(), Integer.parseInt(p[3]), Integer.parseInt(p[4]));
                    r1.send("PUB;tpf-lider;POSSE;r1;" + p[1] + ";" + HexFormat.of().formatHex(hash.digest()));
                    assertTrue(ronda.get(3, TimeUnit.SECONDS));
                    assertEquals(i + 1, c.contar("POSSE_OK"));
                    assertTrue(r1.pedidosPosse.isEmpty());
                    if (i == 0) {
                        assertNotNull(r1.manifestosRecebidos.poll(3, TimeUnit.SECONDS));
                        assertEquals(1, c.contar("MANIFESTO"));
                    } else {
                        assertEquals(1, c.contar("MANIFESTO"));
                    }
                }
                assertTrue(c.tem("r1"));
            } finally {
                e.shutdownNow(); assertTrue(e.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void cancelarRondaNaoLibertaReservaDeStoreIndependente() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 15000)) {
            c.copia("r1", 1000000, -510); // sem espaco para ser destino
            StoreReplica r2 = c.ligar("r2");
            r2.responderStore = false;
            ExecutorService e = Executors.newSingleThreadExecutor();
            try {
                Future<Boolean> ronda = e.submit(c.leader::rondaReconciliacao);
                assertEquals(c.selado.id(), r2.storesRecebidos.poll(3, TimeUnit.SECONDS));
                long reservaRonda = c.leader.reservaAtual("r2");
                assertEquals(c.selado.ciphertext().length, reservaRonda);
                // A selagem inicial e independente do Reconciler.
                c.leader.registar("teste", "arquivo", "replicacao inicial independente");
                String outro = r2.storesRecebidos.poll(3, TimeUnit.SECONDS);
                assertNotNull(outro); assertNotEquals(c.selado.id(), outro);
                long reservaExterna = c.catalogo.get(outro).size();
                assertEquals(reservaRonda + reservaExterna, c.leader.reservaAtual("r2"));
                c.leader.pararReconciliador();
                assertTrue(ronda.get(3, TimeUnit.SECONDS));
                assertEquals(reservaExterna, c.leader.reservaAtual("r2"));
                assertFalse(c.tem("r2"));
                assertTrue(r2.pedidosPosse.isEmpty());
                assertTrue(r2.manifestosRecebidos.isEmpty());
                r2.send("PUB;tpf-lider;ACK;r2;" + c.selado.id() + ";" + c.selado.id());
                r2.send("PUB;tpf-lider;ACK;r2;" + outro + ";" + outro);
                aguardarProcessamento(r2, c.eventos, -511);
                assertEquals(0, c.leader.reservaAtual("r2"));
                assertFalse(c.tem("r2"));
                assertTrue(c.catalogo.get(outro).replicas().contains("r2"));
            } finally {
                e.shutdownNow(); assertTrue(e.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void fechoLiderCancelaStoreDaRondaSemDeadlock() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 15000)) {
            c.copia("r1", 1000000, -520);
            StoreReplica r2 = c.ligar("r2"); r2.responderStore = false;
            ExecutorService e = Executors.newFixedThreadPool(2);
            try {
                Future<Boolean> ronda = e.submit(c.leader::rondaReconciliacao);
                assertEquals(c.selado.id(), r2.storesRecebidos.poll(3, TimeUnit.SECONDS));
                assertTrue(c.leader.reservaAtual("r2") > 0);
                Future<?> fecho = e.submit(() -> { c.leader.close(); return null; });
                fecho.get(5, TimeUnit.SECONDS);
                assertTrue(ronda.get(3, TimeUnit.SECONDS));
                assertEquals(0, c.leader.reservaAtual("r2"));
                assertFalse(c.tem("r2"));
                assertFalse(c.leader.rondaReconciliacao());
                c.leader.close(); // idempotente
            } finally {
                e.shutdownNow(); assertTrue(e.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void cancelarPosseDaRondaNaoCancelaPosseManual() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 1, false, 15000)) {
            StoreReplica r1 = c.copia("r1", 1000, -530);
            String manual = c.leader.pedirPosse(c.selado.id(), "r1").orElseThrow();
            String d1 = r1.pedidosPosse.poll(3, TimeUnit.SECONDS);
            assertNotNull(d1); assertTrue(d1.startsWith("POSSE?;" + manual + ";"));
            ExecutorService e = Executors.newSingleThreadExecutor();
            try {
                Future<Boolean> ronda = e.submit(c.leader::rondaReconciliacao);
                String d2 = r1.pedidosPosse.poll(3, TimeUnit.SECONDS);
                assertNotNull(d2); assertNotEquals(d1, d2);
                c.leader.pararReconciliador();
                assertTrue(ronda.get(3, TimeUnit.SECONDS));
                // Resposta incorreta da ronda cancelada nao remove a copia.
                String pedidoCancelado = d2.split(";", -1)[1];
                r1.send("PUB;tpf-lider;POSSE;r1;" + pedidoCancelado + ";" + "0".repeat(64));
                aguardarProcessamento(r1, c.eventos, -531);
                assertTrue(c.tem("r1"));
                assertEquals(1, c.contar("POSSE_REJEITADO"));
                // A resposta manual continua valida.
                String[] p = d1.split(";", -1);
                MessageDigest hash = MessageDigest.getInstance("SHA-256");
                hash.update(Base64.getDecoder().decode(p[5]));
                hash.update(c.selado.ciphertext(), Integer.parseInt(p[3]), Integer.parseInt(p[4]));
                r1.send("PUB;tpf-lider;POSSE;r1;" + manual + ";" + HexFormat.of().formatHex(hash.digest()));
                aguardarProcessamento(r1, c.eventos, -532);
                assertEquals(1, c.contar("POSSE_OK"));
                assertEquals(0, c.contar("POSSE_FALHOU"));
                assertTrue(c.tem("r1"));
            } finally {
                e.shutdownNow(); assertTrue(e.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    // REPLICA SIMULADA PARA OS TESTES

    private ChunkCrypto.Sealed chunkRecuperacao(CenarioReparacao c, long de, long ate,
                                                String... copias) throws Exception {
        Chunk chunk = new Chunk();
        for (long lsn = de; lsn <= ate; lsn++)
            chunk.adicionar(new Registo(lsn, 123, "autor", "arquivo", "texto-" + lsn));
        ChunkCrypto crypto = new ChunkCrypto(ChunkCrypto.carregarOuGerarMasterKey(temporary.resolve("master.key")));
        ChunkCrypto.Sealed selado = crypto.seal(chunk.serializar(1024));
        c.catalogo.add(selado.id(), de, ate, selado.ciphertext().length);
        for (String id : copias) c.catalogo.ack(selado.id(), id, 1);
        return selado;
    }

    @Test
    void recuperacaoParcialIntervaloOrdenadoSemLeituraLocal() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var r = c.ligar("r1");
            var b = chunkRecuperacao(c, 14, 16, "r1");
            var a = chunkRecuperacao(c, 11, 13, "r1");
            r.fontesFetch.put(a.id(), a);
            r.fontesFetch.put(b.id(), b);
            byte[] catalogoAntes = Files.readAllBytes(temporary.resolve("catalogo.txt"));
            byte[] logAntes = Files.readAllBytes(temporary.resolve("registos.log"));
            assertFalse(Files.exists(temporary.resolve("selados").resolve(a.id() + ".bin")));
            var res = c.leader.recuperarDetalhado(12, 15);
            assertTrue(res.completo());
            assertEquals(List.of(12L, 13L, 14L, 15L), res.registos().stream().map(Registo::lsn).toList());
            assertEquals(List.of("texto-12", "texto-13", "texto-14", "texto-15"),
                    res.registos().stream().map(Registo::texto).toList());
            assertEquals(List.of("r1"), res.replicasUsadas());
            assertArrayEquals(catalogoAntes, Files.readAllBytes(temporary.resolve("catalogo.txt")));
            assertArrayEquals(logAntes, Files.readAllBytes(temporary.resolve("registos.log")));
            assertEquals(0, r.stores);
            assertEquals(0, c.leader.pedidosFetchPendentes());
        }
    }

    @Test
    void recuperacaoParcialPrefereRttValidoEUsaSuspeita() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var lenta = c.ligar("r1");
            var rapida = c.ligar("r2");
            var semRtt = c.ligar("r3");
            var selado = chunkRecuperacao(c, 11, 11, "r1", "r2", "r3");
            lenta.fonteFetch = rapida.fonteFetch = semRtt.fonteFetch = selado;
            c.rttTeste.put("r1", 100L);
            c.rttTeste.put("r2", 10L);
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70_000);
            assertEquals(List.of("r2", "r1", "r3"), c.leader.fontesRecuperacao(c.catalogo.get(selado.id())));
            assertTrue(c.leader.recuperarDetalhado(11, 11).completo());
            assertNotNull(rapida.pedidosFetch.poll());
            assertTrue(lenta.pedidosFetch.isEmpty());
            assertTrue(semRtt.pedidosFetch.isEmpty());
        }
    }

    @Test
    void recuperacaoParcialFallbackHashEGcmPreservaCatalogo() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var hash = c.ligar("r1");
            var gcm = c.ligar("r2");
            var boa = c.ligar("r3");
            var selado = chunkRecuperacao(c, 11, 12, "r1", "r2", "r3");
            hash.fonteFetch = gcm.fonteFetch = boa.fonteFetch = selado;
            hash.corromperFetch = true;
            gcm.corromperGcmFetch = true;
            byte[] antes = Files.readAllBytes(temporary.resolve("catalogo.txt"));
            var res = c.leader.recuperarDetalhado(11, 12);
            assertTrue(res.completo());
            assertEquals(List.of("r3"), res.replicasUsadas());
            assertEquals(List.of(selado.id() + ";r1", selado.id() + ";r2"), res.falhasIntegridade());
            assertEquals(2, c.contar("INTEGRIDADE"));
            assertEquals(0, c.contar("DATA_CORROMPIDO"));
            assertArrayEquals(antes, Files.readAllBytes(temporary.resolve("catalogo.txt")));
            assertEquals(0, hash.stores + gcm.stores + boa.stores);
        }
    }

    @Test
    void recuperacaoParcialTimeoutFallbackELacunas() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var semResposta = c.ligar("r1");
            var boa = c.ligar("r2");
            var selado = chunkRecuperacao(c, 12, 13, "r1", "r2");
            boa.fonteFetch = selado;
            var res = c.leader.recuperarDetalhado(11, 14);
            assertFalse(res.completo());
            assertEquals(List.of(new Recovery.Intervalo(11, 11), new Recovery.Intervalo(14, 14)), res.emFalta());
            assertEquals(List.of(12L, 13L), res.registos().stream().map(Registo::lsn).toList());
            assertEquals(1, c.contar("FETCH_TIMEOUT"));
            assertEquals(0, c.contar("INTEGRIDADE"));
            assertEquals(2, c.contar("ERRO"));
            assertTrue(res.falhasIntegridade().isEmpty());
            assertEquals(0, c.leader.pedidosFetchPendentes());
            assertNotNull(semResposta.pedidosFetch.poll());
        }
    }

    @Test
    void recuperacaoParcialInterrompeApenasPedidoProprio() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 2, false, 5000)) {
            var r = c.ligar("r1");
            var selado = chunkRecuperacao(c, 11, 11, "r1");
            var exec = Executors.newFixedThreadPool(2);
            var thread = new AtomicReference<Thread>();
            var terminou = new CountDownLatch(1);
            try {
                Future<Boolean> leitura = exec.submit(() -> {
                    thread.set(Thread.currentThread());
                    try { c.leader.recuperarDetalhado(11, 11); return false; }
                    catch (InterruptedException e) { return Thread.currentThread().isInterrupted(); }
                    finally { terminou.countDown(); }
                });
                assertNotNull(r.pedidosFetch.poll(3, TimeUnit.SECONDS));
                Future<Recovery.Resultado> independente = exec.submit(() -> c.leader.recuperarDetalhado(11, 11));
                String fetch = r.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                thread.get().interrupt();
                assertTrue(terminou.await(3, TimeUnit.SECONDS));
                assertTrue(leitura.get(3, TimeUnit.SECONDS));
                assertEquals(1, c.leader.pedidosFetchPendentes());
                // O segundo pedido continua ativo e pode ser concluido normalmente.
                String[] f = fetch.split(";", -1);
                r.send("PUB;tpf-lider;" + Wire.encodeData(new Wire.DataMessage(
                        "r1", f[1], selado.id(), selado.keyVersion(), selado.salt(), selado.nonce(), selado.ciphertext())));
                assertTrue(independente.get(3, TimeUnit.SECONDS).completo());
                assertEquals(0, c.leader.pedidosFetchPendentes());
            } finally { exec.shutdownNow(); }
        }
    }

    @Test
    void recuperacaoParcialRejeitaDataDeSessaoSubstituida() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 2, false, 3000)) {
            var antiga = c.ligar("r1");
            var boa = c.ligar("r2");
            var selado = chunkRecuperacao(c, 11, 11, "r1", "r2");
            boa.fonteFetch = selado;
            var exec = Executors.newSingleThreadExecutor();
            try {
                Future<Recovery.Resultado> leitura = exec.submit(() -> c.leader.recuperarDetalhado(11, 11));
                String fetch = antiga.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                long sessaoAntiga = c.leader.sessaoReplicaParaTeste("r1");
                antiga.closeBlocking();
                var nova = new StoreReplica(c.port, "r1", null, antiga.keys);
                c.ligacoes.add(nova);
                assertTrue(nova.connectBlocking(3, TimeUnit.SECONDS));
                assertTrue(nova.authenticated.await(5, TimeUnit.SECONDS));
                aguardarProcessamento(nova, c.eventos, -601);
                String data = Wire.encodeData(new Wire.DataMessage("r1", fetch.split(";", -1)[1],
                        selado.id(), selado.keyVersion(), selado.salt(), selado.nonce(), selado.ciphertext()));
                c.leader.receberData("r1", sessaoAntiga, data);
                nova.send("PUB;tpf-lider;" + data);
                aguardarProcessamento(nova, c.eventos, -602);
                var res = leitura.get(5, TimeUnit.SECONDS);
                assertTrue(res.completo());
                assertEquals(List.of("r2"), res.replicasUsadas());
                assertEquals(0, c.contar("INTEGRIDADE"));
                assertTrue(c.contar("DATA_REJEITADO") >= 1);
                assertEquals(0, c.leader.pedidosFetchPendentes());
            } finally { exec.shutdownNow(); }
        }
    }

    @Test
    void recuperacaoParcialSemFonteNaoUsaSeladosMesmoQuandoExistem() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var selado = chunkRecuperacao(c, 11, 12, "r1");
            selado.gravar(temporary.resolve("selados"));
            var res = c.leader.recuperarDetalhado(11, 12);
            assertFalse(res.completo());
            assertTrue(res.registos().isEmpty());
            assertEquals(List.of(new Recovery.Intervalo(11, 12)), res.emFalta());
            assertEquals(1, c.contar("ERRO"));
            assertEquals(0, c.contar("INTEGRIDADE"));
            assertEquals(0, c.leader.pedidosFetchPendentes());
        }
    }

    @Test
    void recuperarApiEstritaDevolveIntervaloCompleto() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var r = c.ligar("r1");
            var b = chunkRecuperacao(c, 14, 16, "r1");
            var a = chunkRecuperacao(c, 11, 13, "r1");
            r.fontesFetch.put(a.id(), a);
            r.fontesFetch.put(b.id(), b);

            List<Registo> registos = c.leader.recuperar(12, 15);

            assertEquals(List.of(12L, 13L, 14L, 15L),
                    registos.stream().map(Registo::lsn).toList());
            assertEquals(List.of("texto-12", "texto-13", "texto-14", "texto-15"),
                    registos.stream().map(Registo::texto).toList());
            assertEquals(0, c.contar("ERRO"));
            assertEquals(0, c.leader.pedidosFetchPendentes());
        }
    }

    @Test
    void recuperarApiEstritaLancaExcecaoComResultadoParcial() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false)) {
            var corrompida = c.ligar("r1");
            var boa = c.ligar("r2");
            var selado = chunkRecuperacao(c, 12, 13, "r1", "r2");
            corrompida.fonteFetch = boa.fonteFetch = selado;
            corrompida.corromperFetch = true;
            byte[] antes = Files.readAllBytes(temporary.resolve("catalogo.txt"));

            var erro = assertThrows(RecuperacaoIncompletaException.class,
                    () -> c.leader.recuperar(11, 14));
            Recovery.Resultado resultado = erro.resultado();

            assertFalse(resultado.completo());
            assertEquals(List.of(12L, 13L),
                    resultado.registos().stream().map(Registo::lsn).toList());
            assertEquals(List.of("texto-12", "texto-13"),
                    resultado.registos().stream().map(Registo::texto).toList());
            assertEquals(List.of(new Recovery.Intervalo(11, 11),
                    new Recovery.Intervalo(14, 14)), resultado.emFalta());
            assertEquals(List.of("r2"), resultado.replicasUsadas());
            assertEquals(List.of(selado.id() + ";r1"), resultado.falhasIntegridade());
            assertEquals(1, c.contar("INTEGRIDADE"));
            assertEquals(2, c.contar("ERRO"));
            assertArrayEquals(antes, Files.readAllBytes(temporary.resolve("catalogo.txt")));
            assertEquals(0, c.leader.pedidosFetchPendentes());

            // A API detalhada continua a devolver o resultado parcial sem excecao.
            assertEquals(resultado, c.leader.recuperarDetalhado(11, 14));
            assertEquals(0, c.leader.pedidosFetchPendentes());
        }
    }

    // COMANDOS DISCORD: exercitar as mesmas APIs usadas pelo adapter JDA.
    @Test
    void discordRecuperacaoAssincronaAguardaDataSemBloquearChamador() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(false, 2, false, 15000)) {
            var r = c.ligar("r1");
            var selado = chunkRecuperacao(c, 11, 11, "r1");
            var respostas = new LinkedBlockingQueue<DiscordRespostas.Resposta>();
            // Submeter sem aguardar DATA, que apenas o teste enviara.
            var chamador = Executors.newSingleThreadExecutor();
            try {
                chamador.submit(() -> c.leader.submeterRecuperacaoDiscord(11, 11, respostas::add))
                        .get(3, TimeUnit.SECONDS);
                String fetch = r.pedidosFetch.poll(3, TimeUnit.SECONDS);
                assertNotNull(fetch);
                assertTrue(respostas.isEmpty());
                r.send("PUB;tpf-lider;" + Wire.encodeData(new Wire.DataMessage(
                        "r1", fetch.split(";", -1)[1], selado.id(), selado.keyVersion(),
                        selado.salt(), selado.nonce(), selado.ciphertext())));
                var resposta = respostas.poll(3, TimeUnit.SECONDS);
                assertNotNull(resposta);
                assertTrue(resposta.texto().startsWith("RECUPERACAO COMPLETA"));
                assertTrue(resposta.texto().contains("texto-11"));
                assertEquals(0, c.leader.pedidosFetchPendentes());
            } finally { chamador.shutdownNow(); }
        }
    }

    @Test
    void configRConvergeSemReiniciarLider() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 3000)) {
            var r1 = c.copia("r1", 900000, -701);
            var r2 = c.copia("r2", 800000, -702);
            var r3 = c.ligar("r3");
            var r4 = c.ligar("r4");
            assertEquals(2, c.leader.fatorReplicacaoAtual());
            assertThrows(IllegalArgumentException.class, () -> c.leader.configurarR(0));
            assertEquals(2, c.leader.fatorReplicacaoAtual());
            c.leader.configurarR(4);
            assertEquals(Math.max(Settings.load().writeMinimum(), 3), c.leader.quorumAtual());
            assertEquals(2, c.leader.repararRonda(1));
            assertEquals(java.util.Set.of("r1", "r2", "r3", "r4"), c.catalogo.get(c.selado.id()).replicas());
            c.leader.configurarR(3);
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + c.selado.id(), r1.deletes.poll(3, TimeUnit.SECONDS));
            assertEquals(java.util.Set.of("r2", "r3", "r4"), c.catalogo.get(c.selado.id()).replicas());
            c.leader.configurarR(2);
            assertEquals(1, c.leader.removerExcedentesRonda());
            assertEquals("DELETE;" + c.selado.id(), r2.deletes.poll(3, TimeUnit.SECONDS));
            assertEquals(java.util.Set.of("r3", "r4"), c.catalogo.get(c.selado.id()).replicas());
            assertEquals(0, c.leader.removerExcedentesRonda());
            for (var r : List.of(r1, r2, r3, r4)) assertEquals(0, c.leader.reservaAtual(r.id));
        }
    }

    @Test
    void estadoContaCopiasNaoMortasEApresentaManifesto() throws Exception {
        // r4 e conhecida, mas nunca envia heartbeat: permanece MORTA.
        var registry = new ReplicaRegistry(temporary);
        assertTrue(registry.register("r4", KeyPairGenerator.getInstance("Ed25519")
                .generateKeyPair().getPublic(), registry.newToken(60000)));
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 3000)) {
            c.ligar("r1");
            c.leader.monitorizarReplicas(System.currentTimeMillis() + 70000);
            c.ligar("r2"); c.ligar("r3");
            c.adicionarChunk(false, "r1", "r2");
            c.adicionarChunk(false, "r1", "r2", "r3");
            c.adicionarChunk(false, "r1", "r4");
            long versao = c.leader.publicarManifesto().orElseThrow();
            var e = c.leader.estadoSistema();
            assertFalse(e.recuperacao());
            assertEquals(4, e.total());
            assertEquals(2, e.abaixoR()); assertEquals(1, e.igualR()); assertEquals(1, e.acimaR());
            assertEquals(versao, e.versaoManifesto());
            assertEquals(0, e.reparacoes());
            assertEquals(ReplicaRegistry.State.SUSPEITA, e.replicas().stream()
                    .filter(r -> r.id().equals("r1")).findFirst().orElseThrow().estado());
            assertEquals(ReplicaRegistry.State.MORTA, e.replicas().stream()
                    .filter(r -> r.id().equals("r4")).findFirst().orElseThrow().estado());
            var resposta = DiscordRespostas.estado(e);
            assertTrue(resposta.texto().contains("abaixo de R: 2 | igual a R: 1 | acima de R: 1"));
            assertTrue(resposta.texto().contains("Versao do manifesto atribuida: " + versao));
        }
    }

    @Test
    void falha4ContaApenasVivasEProvocaReparacaoDesnecessaria() throws Exception {
        try (var propriedades = new PropriedadesFalhaTeste();
             CenarioReparacao c = new CenarioReparacao(true, 3, false, 3000)) {
            StoreReplica a = c.copia("r1", 0, -901);
            c.leader.monitorizarReplicas(System.currentTimeMillis() + Settings.load().suspeitaMs() + 1);
            assertEquals(ReplicaRegistry.State.SUSPEITA, c.leader.estadoSistema().replicas().stream()
                    .filter(r -> r.id().equals("r1")).findFirst().orElseThrow().estado());

            c.copia("r2", 0, -902);
            c.copia("r3", 0, -903);
            propriedades.ativar(4);

            String chunk = c.adicionarChunk(true, "r1", "r2", "r3");
            assertEquals(0, c.leader.repararRonda(2));
            assertTrue(c.temEvento("SUBREPLICADO", chunk + " 2/3"));
            assertTrue(Files.readAllLines(c.eventos).stream()
                    .anyMatch(l -> l.contains(";REPARACAO_INICIO;") && l.endsWith(";" + chunk)));
            assertTrue(c.temEvento("REPARACAO_SEM_DESTINO", chunk));
            assertEquals(3, c.catalogo.get(chunk).replicas().size());
            assertNull(a.error.get());
        }
    }

    @Test
    void estadoReparacaoEmCursoEAlteracaoRComAckPendente() throws Exception {
        try (CenarioReparacao c = new CenarioReparacao(true, 2, false, 15000)) {
            var r1 = c.copia("r1", 900000, -704);
            var r2 = c.ligar("r2");
            r2.responderStore = false;
            var executor = Executors.newSingleThreadExecutor();
            try {
                var ronda = executor.submit(() -> c.leader.repararRonda(1));
                assertEquals(c.selado.id(), r2.storesRecebidos.poll(3, TimeUnit.SECONDS));
                assertEquals(1, c.leader.estadoSistema().reparacoes());
                c.leader.configurarR(1);
                assertEquals(1, c.leader.estadoSistema().igualR());
                r2.send("PUB;tpf-lider;ACK;r2;" + c.selado.id() + ";" + c.selado.id());
                assertEquals(1, ronda.get(3, TimeUnit.SECONDS));
                assertEquals(0, c.leader.estadoSistema().reparacoes());
                assertEquals(1, c.leader.estadoSistema().acimaR());
                assertEquals(1, c.leader.removerExcedentesRonda());
                assertEquals("DELETE;" + c.selado.id(), r1.deletes.poll(3, TimeUnit.SECONDS));
                assertEquals(1, c.leader.estadoSistema().igualR());
                assertEquals(0, c.leader.reservaAtual("r2"));
            } finally { executor.shutdownNow(); }
        }
    }

    private static final class StoreReplica
            extends WebSocketClient {

        final String id;
        final String token;
        final KeyPair keys;

        final CountDownLatch authenticated =
                new CountDownLatch(1);

        final AtomicReference<Throwable> error =
                new AtomicReference<>();

        volatile int stores;
        final java.util.Set<String> chunksFisicos = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final LinkedBlockingQueue<String> storesRecebidos = new LinkedBlockingQueue<>();
        volatile boolean responderStore = true;
        volatile ChunkCrypto.Sealed fonteFetch;
        volatile boolean corromperFetch;
        volatile boolean corromperGcmFetch;
        final java.util.Map<String, ChunkCrypto.Sealed> fontesFetch = new java.util.concurrent.ConcurrentHashMap<>();
        final LinkedBlockingQueue<String> pedidosFetch = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String> manifestosRecebidos = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String> pedidosManifesto = new LinkedBlockingQueue<>();


        final LinkedBlockingQueue<String> deletes =
                new LinkedBlockingQueue<>();

        final LinkedBlockingQueue<String> pedidosInventario =
                new LinkedBlockingQueue<>();

        final LinkedBlockingQueue<String> pedidosPosse =
                new LinkedBlockingQueue<>();


        // CONSTRUTORES

        StoreReplica(
                int port,
                String id,
                String token) throws Exception {

            this(
                    port,
                    id,
                    token,
                    KeyPairGenerator
                            .getInstance("Ed25519")
                            .generateKeyPair());
        }

        StoreReplica(
                int port,
                String id,
                String token,
                KeyPair keys) throws Exception {

            super(new URI("ws://127.0.0.1:" + port));

            this.id = id;
            this.token = token;
            this.keys = keys;
        }


        // ABERTURA DA LIGACAO

        @Override
        public void onOpen(ServerHandshake handshake) {

            if (token == null) {

                send("OLA;" + id);

            } else {

                send("OLA;" + id + ";"
                        + Base64.getEncoder()
                        .encodeToString(
                                keys.getPublic().getEncoded())
                        + ";" + token);
            }
        }


        // RECECAO DE MENSAGENS

        @Override
        public void onMessage(String message) {

            try {

                String[] messageFields =
                        message.split(";", 3);


                // DESAFIO DE AUTENTICACAO

                if ("DESAFIO".equals(messageFields[0])) {

                    Signature signature =
                            Signature.getInstance("Ed25519");

                    signature.initSign(keys.getPrivate());

                    signature.update(
                            ("tpf-registo|" + id
                                    + "|" + messageFields[1])
                                    .getBytes(
                                            StandardCharsets.UTF_8));

                    send("PROVA;" + id + ";"
                            + Base64.getEncoder()
                            .encodeToString(
                                    signature.sign()));


                    // AUTENTICACAO CONCLUIDA

                } else if ("OK".equals(messageFields[0])) {

                    send("SUB;tpf-r-" + id);
                    send("SUB;tpf-ctl");

                    send("PUB;tpf-lider;HB;"
                            + id + ";0;1000000;0;0;0");

                    authenticated.countDown();


                    // MENSAGENS DO HUB

                } else if ("MSG".equals(messageFields[0])
                        && messageFields.length == 3) {

                    String payload = messageFields[2];


                    // INVENTARIO?

                    if (payload.startsWith("INVENTARIO?;")) {

                        pedidosInventario.add(payload);

                        return;
                    }


                    // DELETE

                    if (payload.startsWith("DELETE;")) {

                        chunksFisicos.remove(payload.substring("DELETE;".length()));
                        deletes.add(payload);

                        return;
                    }


                    // POSSE?

                    if (payload.startsWith("POSSE?;")) {

                        pedidosPosse.add(payload);

                        return;
                    }


                    // FETCH
                    if (payload.startsWith("FETCH;")) {
                        pedidosFetch.add(payload);
                        String[] f = payload.split(";", -1);
                        ChunkCrypto.Sealed fonte = f.length == 3
                                ? fontesFetch.getOrDefault(f[2], fonteFetch) : null;
                        if (fonte != null && f.length == 3 && fonte.id().equals(f[2])) {
                            byte[] bytes = fonte.ciphertext().clone();
                            if (corromperFetch) bytes[0] ^= 1;
                            byte[] nonce = fonte.nonce().clone();
                            if (corromperGcmFetch) nonce[0] ^= 1;
                            Base64.Encoder enc = Base64.getEncoder();
                            send("PUB;tpf-lider;DATA;" + id + ";" + f[1] + ";" + f[2]
                                    + ";" + fonte.keyVersion() + ";" + enc.encodeToString(fonte.salt())
                                    + ";" + enc.encodeToString(nonce) + ";" + enc.encodeToString(bytes));
                        }
                        return;
                    }

                    if (payload.startsWith("MANIFESTO?;")) {
                        pedidosManifesto.add(payload);
                        return;
                    }

                    if (payload.startsWith("MANIFESTO;")) {
                        Wire.decodeManifesto(payload);
                        manifestosRecebidos.add(payload);
                        return;
                    }

                    // STORE

                    String[] store = payload.split(";", 4);

                    assertEquals("STORE", store[0]);

                    assertEquals(4, store.length);

                    assertEquals(
                            3,
                            new String(
                                    Base64.getDecoder()
                                            .decode(store[2]),
                                    StandardCharsets.UTF_8)
                                    .split(";", -1).length);

                    byte[] ciphertext =
                            Base64.getDecoder().decode(store[3]);

                    String hash =
                            HexFormat.of().formatHex(
                                    MessageDigest
                                            .getInstance("SHA-256")
                                            .digest(ciphertext));

                    assertEquals(store[1], hash);

                    chunksFisicos.add(store[1]);
                    stores++;
                    storesRecebidos.add(store[1]);

                    if (responderStore) {
                        send("PUB;tpf-lider;ACK;" + id + ";" + store[1] + ";" + hash);
                    }
                }

            } catch (Throwable failure) {

                error.compareAndSet(null, failure);
            }
        }


        // ENCERRAMENTO

        @Override
        public void onClose(
                int code,
                String reason,
                boolean remote) {
        }

        @Override
        public void onError(Exception failure) {

            error.compareAndSet(null, failure);
        }
    }
}
