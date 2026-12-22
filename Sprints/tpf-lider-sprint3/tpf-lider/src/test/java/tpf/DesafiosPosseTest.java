package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class DesafiosPosseTest {

    @TempDir
    Path temporary;

    private final ChunkCrypto crypto =
            new ChunkCrypto(new byte[32]);


    // TESTE 1 - PADDING MINIMO

    @Test
    void paddingMinimoPreservaRegistos()
            throws Exception {

        Chunk chunk = new Chunk();

        Registo registo = new Registo(
                1, 1000, "Artur", "arquivo", "teste");

        chunk.adicionar(registo);

        int padding = Math.max(
                64, Wire.DESAFIO_BYTES);

        byte[] claro = chunk.serializar(padding);

        assertEquals(1024, claro.length);

        ChunkCrypto.Sealed selado =
                crypto.seal(claro);

        assertTrue(
                selado.ciphertext().length >= 1024);

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        desafios.gerar(selado);

        assertEquals(
                8,
                Files.readAllLines(
                                temporary.resolve("desafios.txt"))
                        .size());

        List<Registo> recuperados =
                Chunk.ler(crypto.open(selado));

        assertEquals(1, recuperados.size());

        assertEquals(
                registo.paraLinhaLog(),
                recuperados.get(0).paraLinhaLog());
    }


    // TESTE 2 - CIPHERTEXT COM EXATAMENTE 1024 BYTES

    @Test
    void tamanhoExatoPermiteOitoDesafios()
            throws Exception {

        // AES-GCM acrescenta uma tag de 16 bytes.
        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[1008]);

        assertEquals(
                1024, selado.ciphertext().length);

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        desafios.gerar(selado);

        List<String> linhas = Files.readAllLines(
                temporary.resolve("desafios.txt"));

        assertEquals(8, linhas.size());

        for (String linha : linhas) {

            String[] campos = linha.split(";", -1);

            assertEquals("0", campos[1]);
            assertEquals("1024", campos[2]);
        }

        verificarDesafios(selado, linhas);
    }


    // TESTE 3 - INTERVALOS, NONCES E HASHES

    @Test
    void geraIntervalosValidosENoncesDistintos()
            throws Exception {

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        desafios.gerar(selado);

        List<String> linhas = Files.readAllLines(
                temporary.resolve("desafios.txt"));

        verificarDesafios(selado, linhas);
    }


    // TESTE 4 - PRESERVACAO DOS REGISTOS ANTERIORES

    @Test
    void preservaDesafiosAnterioresAposReinicio()
            throws Exception {

        ChunkCrypto.Sealed primeiro =
                crypto.seal(new byte[4096]);

        ChunkCrypto.Sealed segundo =
                crypto.seal(new byte[4096]);

        Path ficheiro =
                temporary.resolve("desafios.txt");

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        desafios.gerar(primeiro);

        List<String> anteriores =
                Files.readAllLines(ficheiro);

        assertEquals(8, anteriores.size());

        // Simular reinicio do componente.
        DesafiosPosse recuperado =
                new DesafiosPosse(temporary);

        recuperado.gerar(segundo);

        List<String> atuais =
                Files.readAllLines(ficheiro);

        assertEquals(16, atuais.size());

        assertEquals(
                anteriores,
                atuais.subList(0, 8));

        verificarDesafios(
                segundo, atuais.subList(8, 16));

        Set<String> nonces = new HashSet<>();

        for (String linha : atuais) {
            assertTrue(nonces.add(
                    linha.split(";", -1)[3]));
        }

        // Gerar novamente nao deve duplicar.
        recuperado.gerar(primeiro);

        assertEquals(
                atuais,
                Files.readAllLines(ficheiro));
    }


    // TESTE 5 - CIPHERTEXT INVALIDO

    @Test
    void ciphertextPequenoNaoAlteraDesafios()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        desafios.gerar(
                crypto.seal(new byte[4096]));

        Path ficheiro =
                temporary.resolve("desafios.txt");

        byte[] antes =
                Files.readAllBytes(ficheiro);

        ChunkCrypto.Sealed pequeno =
                crypto.seal(new byte[64]);

        assertThrows(
                IllegalArgumentException.class,
                () -> desafios.gerar(pequeno));

        assertArrayEquals(
                antes,
                Files.readAllBytes(ficheiro));
    }


    // METODO AUXILIAR DE VALIDACAO

    private static void verificarDesafios(
            ChunkCrypto.Sealed selado,
            List<String> linhas) throws Exception {

        assertEquals(8, linhas.size());

        Set<String> nonces = new HashSet<>();

        for (String linha : linhas) {

            String[] campos = linha.split(";", -1);

            assertEquals(5, campos.length);

            assertEquals(selado.id(), campos[0]);

            int inicio =
                    Integer.parseInt(campos[1]);

            int comprimento =
                    Integer.parseInt(campos[2]);

            assertEquals(1024, comprimento);

            assertTrue(inicio >= 0);

            assertTrue(
                    inicio + comprimento
                            <= selado.ciphertext().length);

            byte[] nonce = Base64.getDecoder()
                    .decode(campos[3]);

            assertEquals(32, nonce.length);

            assertTrue(nonces.add(campos[3]));

            byte[] intervalo = Arrays.copyOfRange(
                    selado.ciphertext(),
                    inicio,
                    inicio + comprimento);

            byte[] combinado =
                    new byte[nonce.length
                            + intervalo.length];

            System.arraycopy(
                    nonce, 0,
                    combinado, 0,
                    nonce.length);

            System.arraycopy(
                    intervalo, 0,
                    combinado, nonce.length,
                    intervalo.length);

            String esperado = HexFormat.of()
                    .formatHex(
                            MessageDigest
                                    .getInstance("SHA-256")
                                    .digest(combinado));

            assertEquals(esperado, campos[4]);
        }
    }

    @Test
    void cadaDesafioSoPodeSerConsumidoUmaVez()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        desafios.gerar(selado);

        Set<String> usados = new HashSet<>();

        for (int i = 0; i < 8; i++) {

            DesafiosPosse.Desafio desafio =
                    desafios.consumir(selado.id())
                            .orElseThrow();

            assertTrue(usados.add(desafio.nonce()));
        }

        assertTrue(
                desafios.consumir(selado.id()).isEmpty());

        assertEquals(
                8,
                Files.readAllLines(
                                temporary.resolve("desafios-usados.txt"))
                        .size());

        // O ficheiro original permanece com oito desafios.

        assertEquals(
                8,
                Files.readAllLines(
                                temporary.resolve("desafios.txt"))
                        .size());
    }


    @Test
    void desafioUsadoNaoVoltaAparecerAposReinicio()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        desafios.gerar(selado);

        String primeiroNonce =
                desafios.consumir(selado.id())
                        .orElseThrow()
                        .nonce();

        DesafiosPosse recuperado =
                new DesafiosPosse(temporary);

        recuperado.validarEstado();

        Set<String> restantes = new HashSet<>();

        for (int i = 0; i < 7; i++) {

            String nonce =
                    recuperado.consumir(selado.id())
                            .orElseThrow()
                            .nonce();

            assertNotEquals(primeiroNonce, nonce);

            assertTrue(restantes.add(nonce));
        }

        assertTrue(
                recuperado.consumir(selado.id()).isEmpty());
    }


    @Test
    void falhaDePersistenciaNaoConsomeDesafio()
            throws Exception {

        DesafiosPosse normal =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        normal.gerar(selado);

        String primeiroNonce =
                normal.consumir(selado.id())
                        .orElseThrow()
                        .nonce();

        Path usados =
                temporary.resolve("desafios-usados.txt");

        Path originais =
                temporary.resolve("desafios.txt");

        byte[] antes = Files.readAllBytes(usados);

        byte[] desafiosAntes =
                Files.readAllBytes(originais);

        DesafiosPosse comFalha =
                new DesafiosPosse(
                        temporary,
                        (origem, destino) -> {

                            assertEquals(usados, destino);

                            throw new AtomicMoveNotSupportedException(
                                    origem.toString(),
                                    destino.toString(),
                                    "Falha simulada");
                        });

        assertThrows(
                IOException.class,
                () -> comFalha.consumir(selado.id()));

        assertArrayEquals(
                antes,
                Files.readAllBytes(usados));

        assertArrayEquals(
                desafiosAntes,
                Files.readAllBytes(originais));

        // Continuam disponiveis sete desafios.

        for (int i = 0; i < 7; i++) {

            String nonce =
                    normal.consumir(selado.id())
                            .orElseThrow()
                            .nonce();

            assertNotEquals(primeiroNonce, nonce);
        }

        assertTrue(
                normal.consumir(selado.id()).isEmpty());

        try (var ficheiros = Files.list(temporary)) {

            assertFalse(ficheiros.anyMatch(path ->
                    path.getFileName().toString()
                            .endsWith(".tmp")));
        }
    }


    @Test
    void rejeitaNonceMalformadoNoFicheiroUsados()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        desafios.gerar(selado);

        Path usados =
                temporary.resolve("desafios-usados.txt");

        Files.writeString(usados, "!!!\n");

        byte[] antes = Files.readAllBytes(usados);

        assertThrows(
                IOException.class,
                desafios::validarEstado);

        assertThrows(
                IOException.class,
                () -> desafios.consumir(selado.id()));

        assertArrayEquals(
                antes,
                Files.readAllBytes(usados));
    }


    @Test
    void rejeitaNonceDesconhecidoNoFicheiroUsados()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        desafios.gerar(selado);

        String nonceDesconhecido = Base64.getEncoder()
                .encodeToString(new byte[32]);

        while (Files.readString(
                        temporary.resolve("desafios.txt"))
                .contains(";" + nonceDesconhecido + ";")) {

            byte[] novo = new byte[32];

            new java.security.SecureRandom()
                    .nextBytes(novo);

            nonceDesconhecido = Base64.getEncoder()
                    .encodeToString(novo);
        }

        Path usados =
                temporary.resolve("desafios-usados.txt");

        Files.writeString(
                usados,
                nonceDesconhecido + "\n");

        byte[] antes = Files.readAllBytes(usados);

        assertThrows(
                IOException.class,
                desafios::validarEstado);

        assertThrows(
                IOException.class,
                () -> desafios.consumir(selado.id()));

        assertArrayEquals(
                antes,
                Files.readAllBytes(usados));
    }


    @Test
    void consumoConcorrenteNaoRepeteDesafios()
            throws Exception {

        DesafiosPosse desafios =
                new DesafiosPosse(temporary);

        ChunkCrypto.Sealed selado =
                crypto.seal(new byte[4096]);

        desafios.gerar(selado);

        ExecutorService executor =
                Executors.newFixedThreadPool(8);

        try {

            List<Future<Optional<DesafiosPosse.Desafio>>>
                    resultados = new ArrayList<>();

            // Dezasseis tentativas para apenas oito desafios.

            for (int i = 0; i < 16; i++) {

                resultados.add(executor.submit(
                        () -> desafios.consumir(selado.id())));
            }

            Set<String> nonces = new HashSet<>();

            int consumidos = 0;

            for (var futuro : resultados) {

                var resultado =
                        futuro.get(10, TimeUnit.SECONDS);

                if (resultado.isPresent()) {

                    assertTrue(nonces.add(
                            resultado.get().nonce()));

                    consumidos++;
                }
            }

            assertEquals(8, consumidos);

            assertEquals(8, nonces.size());

            assertTrue(
                    desafios.consumir(selado.id()).isEmpty());

        } finally {

            executor.shutdownNow();
        }
    }
}