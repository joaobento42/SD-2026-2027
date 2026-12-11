package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.*;

public final class DesafiosPosse {

    private static final int NONCE_BYTES = 32;

    @FunctionalInterface
    interface MovimentacaoAtomica {
        void mover(Path origem, Path destino)
                throws IOException;
    }

    public record Desafio(
            String chunkId,
            int inicio,
            int comprimento,
            String nonce,
            String esperado) {

        String linha() {
            return chunkId + ";"
                    + inicio + ";"
                    + comprimento + ";"
                    + nonce + ";"
                    + esperado;
        }
    }

    private final Path ficheiro;
    private final Path ficheiroUsados;

    private final MovimentacaoAtomica movimentacao;

    private final SecureRandom aleatorio =
            new SecureRandom();

    public DesafiosPosse(Path base) {

        this(base, (origem, destino) ->
                Files.move(
                        origem,
                        destino,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING));
    }

    DesafiosPosse(
            Path base,
            MovimentacaoAtomica movimentacao) {

        this.ficheiro = base.resolve("desafios.txt");

        this.ficheiroUsados =
                base.resolve("desafios-usados.txt");

        this.movimentacao =
                Objects.requireNonNull(movimentacao);
    }


    // LEITURA DOS FICHEIROS

    private List<String> lerLinhas(Path path)
            throws IOException {

        try {
            return Files.readAllLines(
                    path, StandardCharsets.UTF_8);

        } catch (NoSuchFileException ignored) {
            return List.of();
        }
    }

    private static boolean nonceValido(String nonce) {

        try {
            byte[] bytes = Base64.getDecoder()
                    .decode(nonce);

            return bytes.length == NONCE_BYTES
                    && Base64.getEncoder()
                    .encodeToString(bytes)
                    .equals(nonce);

        } catch (IllegalArgumentException error) {
            return false;
        }
    }

    private Map<String, Desafio> carregarDesafios()
            throws IOException {

        Map<String, Desafio> resultado =
                new LinkedHashMap<>();

        Map<String, Integer> contagens =
                new HashMap<>();

        List<String> linhas = lerLinhas(ficheiro);

        for (int i = 0; i < linhas.size(); i++) {

            String[] campos =
                    linhas.get(i).split(";", -1);

            try {

                if (campos.length != 5
                        || !campos[0].matches("[a-f0-9]{64}")
                        || !nonceValido(campos[3])
                        || !campos[4].matches("[a-f0-9]{64}")) {

                    throw new IllegalArgumentException();
                }

                int inicio =
                        Integer.parseInt(campos[1]);

                int comprimento =
                        Integer.parseInt(campos[2]);

                if (inicio < 0
                        || comprimento != Wire.DESAFIO_BYTES
                        || inicio > Integer.MAX_VALUE
                        - comprimento) {

                    throw new IllegalArgumentException();
                }

                Desafio desafio = new Desafio(
                        campos[0],
                        inicio,
                        comprimento,
                        campos[3],
                        campos[4]);

                if (resultado.putIfAbsent(
                        desafio.nonce(), desafio) != null) {

                    throw new IllegalArgumentException(
                            "Nonce duplicado");
                }

                contagens.merge(
                        desafio.chunkId(), 1, Integer::sum);

            } catch (IllegalArgumentException error) {

                throw new IOException(
                        "desafios.txt invalido na linha "
                                + (i + 1), error);
            }
        }

        for (var entrada : contagens.entrySet()) {

            if (entrada.getValue()
                    != Wire.DESAFIOS_POR_CHUNK) {

                throw new IOException(
                        "Conjunto de desafios incompleto: "
                                + entrada.getKey());
            }
        }

        return resultado;
    }


    // CARREGAR DESAFIOS USADOS

    private Set<String> carregarUsados(
            Map<String, Desafio> conhecidos)
            throws IOException {

        Set<String> usados = new LinkedHashSet<>();

        List<String> linhas =
                lerLinhas(ficheiroUsados);

        for (int i = 0; i < linhas.size(); i++) {

            String nonce = linhas.get(i);

            if (!nonceValido(nonce)) {

                throw new IOException(
                        "Nonce malformado em desafios-usados.txt"
                                + ", linha " + (i + 1));
            }

            if (!conhecidos.containsKey(nonce)) {

                throw new IOException(
                        "Nonce desconhecido em desafios-usados.txt"
                                + ", linha " + (i + 1));
            }

            if (!usados.add(nonce)) {

                throw new IOException(
                        "Nonce duplicado em desafios-usados.txt"
                                + ", linha " + (i + 1));
            }
        }

        return usados;
    }

    public synchronized void validarEstado()
            throws IOException {

        carregarUsados(carregarDesafios());
    }


    // GERAR OITO DESAFIOS

    public synchronized void gerar(
            ChunkCrypto.Sealed selado)
            throws IOException, GeneralSecurityException {

        byte[] ciphertext = selado.ciphertext();

        int comprimento = Wire.DESAFIO_BYTES;

        if (ciphertext.length < comprimento) {

            throw new IllegalArgumentException(
                    "Ciphertext demasiado pequeno");
        }

        if (!ChunkCrypto.sha256Hex(ciphertext)
                .equals(selado.id())) {

            throw new IllegalArgumentException(
                    "ChunkId nao corresponde ao ciphertext");
        }

        Map<String, Desafio> existentes =
                carregarDesafios();

        carregarUsados(existentes);

        long quantidade = existentes.values()
                .stream()
                .filter(d -> d.chunkId().equals(selado.id()))
                .count();

        if (quantidade == Wire.DESAFIOS_POR_CHUNK) {
            return;
        }

        Set<String> nonces =
                new HashSet<>(existentes.keySet());

        List<String> linhas = new ArrayList<>();

        for (Desafio d : existentes.values()) {
            linhas.add(d.linha());
        }

        for (int i = 0;
             i < Wire.DESAFIOS_POR_CHUNK;
             i++) {

            int inicio = aleatorio.nextInt(
                    ciphertext.length - comprimento + 1);

            byte[] nonce = new byte[NONCE_BYTES];

            String nonceBase64;

            do {

                aleatorio.nextBytes(nonce);

                nonceBase64 = Base64.getEncoder()
                        .encodeToString(nonce);

            } while (!nonces.add(nonceBase64));

            MessageDigest digest =
                    MessageDigest.getInstance("SHA-256");

            digest.update(nonce);

            digest.update(
                    ciphertext,
                    inicio,
                    comprimento);

            String esperado = HexFormat.of()
                    .formatHex(digest.digest());

            Desafio desafio = new Desafio(
                    selado.id(),
                    inicio,
                    comprimento,
                    nonceBase64,
                    esperado);

            linhas.add(desafio.linha());
        }

        escreverAtomicamente(ficheiro, linhas);
    }


    // CONSUMIR UM DESAFIO AINDA NAO USADO

    public synchronized Optional<Desafio> consumir(
            String chunkId) throws IOException {

        if (chunkId == null
                || !chunkId.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "ChunkId invalido");
        }

        Map<String, Desafio> conhecidos =
                carregarDesafios();

        Set<String> usados =
                carregarUsados(conhecidos);

        List<Desafio> disponiveis =
                conhecidos.values().stream()

                        .filter(d ->
                                d.chunkId().equals(chunkId))

                        .filter(d ->
                                !usados.contains(d.nonce()))

                        .toList();

        if (disponiveis.isEmpty()) {
            return Optional.empty();
        }

        Desafio escolhido = disponiveis.get(
                aleatorio.nextInt(disponiveis.size()));

        usados.add(escolhido.nonce());

        // Persistir ANTES de devolver o desafio.
        escreverAtomicamente(
                ficheiroUsados,
                new ArrayList<>(usados));

        return Optional.of(escolhido);
    }


    // ESCRITA ATOMICA

    private void escreverAtomicamente(
            Path destino,
            List<String> linhas) throws IOException {

        Path temporario = Files.createTempFile(
                destino.toAbsolutePath().getParent(),
                "desafios-",
                ".tmp");

        try {

            String conteudo = linhas.isEmpty()
                    ? ""
                    : String.join("\n", linhas) + "\n";

            byte[] bytes = conteudo.getBytes(
                    StandardCharsets.UTF_8);

            try (FileChannel canal = FileChannel.open(
                    temporario,
                    StandardOpenOption.WRITE)) {

                ByteBuffer buffer =
                        ByteBuffer.wrap(bytes);

                while (buffer.hasRemaining()) {
                    canal.write(buffer);
                }

                canal.force(true);
            }

            movimentacao.mover(temporario, destino);

        } catch (IOException | RuntimeException error) {

            try {
                Files.deleteIfExists(temporario);

            } catch (IOException limpeza) {

                error.addSuppressed(limpeza);
            }

            throw error;
        }
    }
}