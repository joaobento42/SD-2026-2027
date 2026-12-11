package tpf.replica;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaPosseTest {

    @TempDir
    Path temporary;

    private static String hash(byte[] dados)
            throws Exception {

        return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256")
                        .digest(dados));
    }

    private static String hashPosse(
            byte[] nonce, byte[] bytes)
            throws Exception {

        byte[] combinado =
                new byte[nonce.length + bytes.length];

        System.arraycopy(
                nonce, 0,
                combinado, 0,
                nonce.length);

        System.arraycopy(
                bytes, 0,
                combinado, nonce.length,
                bytes.length);

        return hash(combinado);
    }

    private static String desafio(
            String chunkId,
            long inicio,
            int comprimento,
            byte[] nonce) {

        return "POSSE?;P1;"
                + chunkId + ";"
                + inicio + ";"
                + comprimento + ";"
                + Base64.getEncoder()
                .encodeToString(nonce);
    }


    // TESTE 1 - INTERVALO CORRETO

    @Test
    void respondeComHashDoIntervaloCorreto()
            throws Exception {

        byte[] dados = {10, 20, 30, 40, 50, 60};

        byte[] nonce = new byte[32];

        nonce[0] = 7;

        String chunkId = hash(dados);

        Files.write(
                temporary.resolve(chunkId + ".bin"),
                dados);

        String mensagem =
                desafio(chunkId, 2, 3, nonce);

        String esperado = hashPosse(
                nonce, new byte[]{30, 40, 50});

        String resposta =
                ReplicaService.calcularRespostaPosse(
                        temporary, "A", mensagem);

        assertEquals(
                "POSSE;A;P1;" + esperado,
                resposta);
    }


    // TESTE 2 - FICHEIRO CORROMPIDO

    @Test
    void respondeMesmoComFicheiroCorrompido()
            throws Exception {

        byte[] original = {10, 20, 30, 40, 50, 60};

        byte[] nonce = new byte[32];

        nonce[0] = 9;

        String chunkId = hash(original);

        String hashOriginal = hashPosse(
                nonce, new byte[]{30, 40, 50});

        byte[] corrompido = original.clone();

        corrompido[3] = 99;

        Files.write(
                temporary.resolve(chunkId + ".bin"),
                corrompido);

        assertNotEquals(
                chunkId, hash(corrompido));

        String resposta =
                ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(chunkId, 2, 3, nonce));

        String hashCorrompido = hashPosse(
                nonce, new byte[]{30, 99, 50});

        assertNotNull(resposta);

        assertEquals(
                "POSSE;A;P1;" + hashCorrompido,
                resposta);

        assertNotEquals(
                "POSSE;A;P1;" + hashOriginal,
                resposta);
    }


    // TESTE 3 - FICHEIRO AUSENTE

    @Test
    void ficheiroAusenteNaoProduzResposta()
            throws Exception {

        String chunkId = "a".repeat(64);

        String resposta =
                ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(
                                chunkId,
                                0,
                                3,
                                new byte[32]));

        assertNull(resposta);
    }


    // TESTE 4 - INTERVALO FORA DO FICHEIRO

    @Test
    void intervaloForaDoFicheiroNaoProduzResposta()
            throws Exception {

        byte[] dados = {10, 20, 30};

        String chunkId = hash(dados);

        Files.write(
                temporary.resolve(chunkId + ".bin"),
                dados);

        assertNull(
                ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(
                                chunkId,
                                2,
                                3,
                                new byte[32])));
    }


    // TESTE 5 - DESAFIOS MALFORMADOS

    @Test
    void rejeitaDesafiosMalformados() {

        String chunkId = "a".repeat(64);

        byte[] nonce = new byte[32];

        // Campos em falta.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary, "A", "POSSE?;P1"));

        // ChunkId invalido.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio("invalido", 0, 3, nonce)));

        // Inicio negativo.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(chunkId, -1, 3, nonce)));

        // Comprimento zero.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(chunkId, 0, 0, nonce)));

        // Comprimento superior ao limite.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(chunkId, 0, 1025, nonce)));

        // Overflow do intervalo.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(
                                chunkId,
                                Long.MAX_VALUE,
                                3,
                                nonce)));

        // Nonce com tamanho incorreto.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        desafio(
                                chunkId,
                                0,
                                3,
                                new byte[12])));

        // Base64 invalido.
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplicaService.calcularRespostaPosse(
                        temporary,
                        "A",
                        "POSSE?;P1;" + chunkId
                                + ";0;3;!!!"));
    }

    @Test
    void posseEncaminhadaPeloWebSocket() throws Exception {

        LinkedBlockingQueue<String> mensagens =
                new LinkedBlockingQueue<>();

        LinkedBlockingQueue<WebSocket> ligacoes =
                new LinkedBlockingQueue<>();

        CountDownLatch iniciado = new CountDownLatch(1);

        AtomicReference<Exception> erro =
                new AtomicReference<>();

        WebSocketServer hub = new WebSocketServer(
                new InetSocketAddress("127.0.0.1", 0)) {

            @Override
            public void onStart() {
                iniciado.countDown();
            }

            @Override
            public void onOpen(
                    WebSocket connection,
                    ClientHandshake handshake) {

                ligacoes.add(connection);
            }

            @Override
            public void onMessage(
                    WebSocket connection,
                    String message) {

                mensagens.add(message);
            }

            @Override
            public void onClose(
                    WebSocket connection,
                    int code,
                    String reason,
                    boolean remote) {
            }

            @Override
            public void onError(
                    WebSocket connection,
                    Exception exception) {

                erro.compareAndSet(null, exception);
            }
        };

        String propriedade = "tpf.replicaBaseDir";

        String valorAnterior =
                System.getProperty(propriedade);

        ReplicaService replica = null;

        try {

            System.setProperty(
                    propriedade, temporary.toString());

            hub.start();

            assertTrue(iniciado.await(
                    3, TimeUnit.SECONDS));

            replica = new ReplicaService(
                    "A",
                    URI.create(
                            "ws://127.0.0.1:" + hub.getPort()),
                    1_000_000,
                    "token-teste");

            // Criar os dados armazenados na replica.

            byte[] dados = {10, 20, 30, 40, 50, 60};

            byte[] nonce = new byte[32];

            nonce[0] = 7;

            String chunkId = hash(dados);

            Path chunks = temporary
                    .resolve("dados-replica-A")
                    .resolve("chunks");

            Files.write(
                    chunks.resolve(chunkId + ".bin"),
                    dados);

            replica.start();

            WebSocket connection =
                    ligacoes.poll(3, TimeUnit.SECONDS);

            assertNotNull(connection);

            // Simular o protocolo de autenticacao.

            String ola = mensagens.poll(
                    3, TimeUnit.SECONDS);

            assertNotNull(ola);
            assertTrue(ola.startsWith("OLA;A;"));

            connection.send(
                    "DESAFIO;"
                            + Base64.getEncoder()
                            .encodeToString(new byte[32]));

            String prova = mensagens.poll(
                    3, TimeUnit.SECONDS);

            assertNotNull(prova);
            assertTrue(prova.startsWith("PROVA;A;"));

            connection.send("OK");

            // Confirmar que a replica subscreveu o topico.

            aguardarMensagemPosse(
                    mensagens, "SUB;tpf-r-A");

            // Enviar o desafio atraves do WebSocket.

            String pedido = desafio(
                    chunkId, 2, 3, nonce);

            connection.send(
                    "MSG;tpf-r-A;" + pedido);

            // Calcular independentemente o hash esperado.

            String esperado = hashPosse(
                    nonce,
                    new byte[]{30, 40, 50});

            // Confirmar a resposta recebida pelo hub.

            aguardarMensagemPosse(
                    mensagens,
                    "PUB;tpf-lider;POSSE;A;P1;" + esperado);

            assertNull(erro.get());

        } finally {

            try {

                if (replica != null) {
                    replica.close();
                }

            } finally {

                try {
                    hub.stop(1000);

                } finally {

                    if (valorAnterior == null) {
                        System.clearProperty(propriedade);
                    } else {
                        System.setProperty(
                                propriedade, valorAnterior);
                    }
                }
            }
        }
    }

    private static void aguardarMensagemPosse(
            LinkedBlockingQueue<String> mensagens,
            String esperada) throws InterruptedException {

        long limite = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(3);

        while (System.nanoTime() < limite) {

            String mensagem = mensagens.poll(
                    100, TimeUnit.MILLISECONDS);

            if (esperada.equals(mensagem)) {
                return;
            }
        }

        fail("Mensagem nao recebida: " + esperada);
    }
}