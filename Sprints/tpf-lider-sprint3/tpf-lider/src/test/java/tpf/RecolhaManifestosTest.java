package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class RecolhaManifestosTest {
    private static RecolhaManifestos preparar(AtomicLong relogio) {
        RecolhaManifestos recolha = new RecolhaManifestos(1_000, relogio::get);
        assertTrue(recolha.solicitar("r1", 1));
        assertTrue(recolha.solicitar("r2", 2));
        assertTrue(recolha.aceitar("r1", 1, 1, new byte[]{1}));
        assertTrue(recolha.aceitar("r2", 2, 3, new byte[]{3}));
        return recolha;
    }

    @Test
    void falha5SelecionaPrimeiroManifestoValidoRecebido() {
        try (var propriedades = new PropriedadesFalhaTeste()) {
            propriedades.ativar(5);
            AtomicLong relogio = new AtomicLong(100);
            RecolhaManifestos recolha = preparar(relogio);
            relogio.set(1_100);
            assertTrue(recolha.terminar(Map.of("r1", 1L, "r2", 2L)));
            assertEquals(1, recolha.selecionado().orElseThrow().versao());
        }
    }

    @Test
    void semFalha5SelecionaVersaoMaisAlta() {
        try (var propriedades = new PropriedadesFalhaTeste()) {
            AtomicLong relogio = new AtomicLong(100);
            RecolhaManifestos recolha = preparar(relogio);
            relogio.set(1_100);
            assertTrue(recolha.terminar(Map.of("r1", 1L, "r2", 2L)));
            assertEquals(3, recolha.selecionado().orElseThrow().versao());
        }
    }
}
