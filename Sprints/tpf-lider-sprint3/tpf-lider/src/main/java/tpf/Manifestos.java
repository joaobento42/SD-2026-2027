package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.GeneralSecurityException;
import java.util.Arrays;

/** Versoes monotónicas e envelope autenticado; sem dependencias de rede. */
final class Manifestos {
    private static final byte[] MARCA = "TPF-MANIFESTO-1\n".getBytes(StandardCharsets.US_ASCII);
    private final Path ficheiro;
    private final ChunkCrypto crypto;
    private long versao;

    Manifestos(Path base, ChunkCrypto crypto) throws IOException {
        this.ficheiro = base.resolve("manifesto-versao.txt");
        this.crypto = crypto;
        try {
            String texto = Files.readString(ficheiro, StandardCharsets.UTF_8).strip();
            if (!texto.matches("[0-9]+")) throw new NumberFormatException("versao invalida");
            versao = Long.parseLong(texto);
        } catch (NoSuchFileException inexistente) {
            versao = 0;
        } catch (NumberFormatException erro) {
            throw new IOException("manifesto-versao.txt invalido", erro);
        }
    }

    synchronized long versaoAtual() { return versao; }

    synchronized long proximaVersao() throws IOException {
        long nova = Math.incrementExact(versao);
        avancarAte(nova);
        return nova;
    }

    synchronized void avancarAte(long nova) throws IOException {
        if (nova < 0) throw new IllegalArgumentException("Versao invalida");
        if (nova <= versao) return;
        Path tmp = Files.createTempFile(ficheiro.toAbsolutePath().getParent(), "manifesto-versao-", ".tmp");
        try {
            ByteBuffer dados = ByteBuffer.wrap((nova + "\n").getBytes(StandardCharsets.UTF_8));
            try (FileChannel canal = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                while (dados.hasRemaining()) canal.write(dados);
                canal.force(true);
            }
            // Sem fallback nao atomico: se falhar, nao publicar nem avancar em memoria.
            Files.move(tmp, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            versao = nova;
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    Wire.ManifestoMessage cifrar(long versao, byte[] catalogo) throws GeneralSecurityException {
        if (versao <= 0) throw new IllegalArgumentException("Versao invalida");
        byte[] claro = ByteBuffer.allocate(Math.addExact(MARCA.length + Long.BYTES, catalogo.length))
                .put(MARCA).putLong(versao).put(catalogo).array();
        ChunkCrypto.Sealed s = crypto.seal(claro);
        return new Wire.ManifestoMessage(versao, s.id(), s.keyVersion(), s.salt(), s.nonce(), s.ciphertext());
    }

    byte[] abrir(Wire.ManifestoMessage m) throws GeneralSecurityException, IOException {
        if (m.versao() <= 0 || m.salt().length != 32 || m.nonce().length != 12 || m.dados().length < 16)
            throw new GeneralSecurityException("Campos de manifesto invalidos");
        // ChunkCrypto.open verifica SHA-256 antes de inicializar/decriptar GCM.
        byte[] claro = crypto.open(new ChunkCrypto.Sealed(m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados()));
        if (claro.length < MARCA.length + Long.BYTES ||
                !Arrays.equals(MARCA, Arrays.copyOf(claro, MARCA.length)))
            throw new GeneralSecurityException("Envelope de manifesto invalido");
        ByteBuffer b = ByteBuffer.wrap(claro);
        b.position(MARCA.length);
        if (b.getLong() != m.versao()) throw new GeneralSecurityException("Versao exterior nao autenticada");
        byte[] catalogo = new byte[b.remaining()];
        b.get(catalogo);
        ChunkCatalog.validarManifesto(catalogo);
        return catalogo;
    }
}
