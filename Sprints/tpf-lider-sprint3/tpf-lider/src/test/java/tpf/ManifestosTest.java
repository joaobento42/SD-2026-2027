package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import static org.junit.jupiter.api.Assertions.*;

class ManifestosTest {
    @TempDir Path temporary;

    @Test void versaoPersistenteMonotonicaAposReinicioERecuperacao() throws Exception {
        ChunkCrypto crypto = new ChunkCrypto(new byte[32]);
        Manifestos m = new Manifestos(temporary, crypto);
        assertEquals(1, m.proximaVersao());
        Manifestos reiniciado = new Manifestos(temporary, crypto);
        assertEquals(2, reiniciado.proximaVersao());
        reiniciado.avancarAte(20);
        reiniciado.avancarAte(3);
        assertEquals(21, new Manifestos(temporary, crypto).proximaVersao());
        assertEquals("21", Files.readString(temporary.resolve("manifesto-versao.txt")).strip());
    }

    @Test void manifestoAutenticaVersaoERejeitaHashOuGcmAdulterado() throws Exception {
        Manifestos m = new Manifestos(temporary, new ChunkCrypto(new byte[32]));
        byte[] catalogo = new ChunkCatalog(temporary).paraManifesto();
        var msg = m.cifrar(7, catalogo);
        assertArrayEquals(catalogo, m.abrir(Wire.decodeManifesto(Wire.encodeManifesto(msg))));
        assertThrows(GeneralSecurityException.class, () -> m.abrir(new Wire.ManifestoMessage(
                8, msg.chunkId(), msg.versaoChave(), msg.salt(), msg.nonce(), msg.dados())));
        byte[] alterado = msg.dados().clone(); alterado[0] ^= 1;
        assertThrows(GeneralSecurityException.class, () -> m.abrir(new Wire.ManifestoMessage(
                7, msg.chunkId(), msg.versaoChave(), msg.salt(), msg.nonce(), alterado)));
        String hashNovo = ChunkCrypto.sha256Hex(alterado);
        assertThrows(GeneralSecurityException.class, () -> m.abrir(new Wire.ManifestoMessage(
                7, hashNovo, msg.versaoChave(), msg.salt(), msg.nonce(), alterado)));
        byte[] chaveErrada = new byte[32]; chaveErrada[0] = 1;
        Manifestos outraChave = new Manifestos(temporary, new ChunkCrypto(chaveErrada));
        assertThrows(GeneralSecurityException.class, () -> outraChave.abrir(msg));
    }

    @Test void versaoNaoAvancaSePersistenciaFalhar() throws Exception {
        Manifestos m = new Manifestos(temporary, new ChunkCrypto(new byte[32]));
        Path alvo = Files.createDirectory(temporary.resolve("manifesto-versao.txt"));
        Files.writeString(alvo.resolve("bloqueio"), "x");
        assertThrows(IOException.class, m::proximaVersao);
        assertEquals(0, m.versaoAtual());
        Files.delete(alvo.resolve("bloqueio")); Files.delete(alvo);
        assertEquals(1, m.proximaVersao());
    }

    @Test void versaoMalformadaRecusaArranque() throws Exception {
        Files.writeString(temporary.resolve("manifesto-versao.txt"), "-1");
        assertThrows(IOException.class, () -> new Manifestos(temporary, new ChunkCrypto(new byte[32])));
    }
}
