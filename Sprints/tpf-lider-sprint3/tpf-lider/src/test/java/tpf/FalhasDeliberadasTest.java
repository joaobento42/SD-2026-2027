package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import static org.junit.jupiter.api.Assertions.*;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class FalhasDeliberadasTest {
    @Test
    void falhasDesativadasPorOmissao() {
        try (var propriedades = new PropriedadesFalhaTeste()) {
            for (int i = 1; i <= 6; i++) assertFalse(FalhasDeliberadas.ativa(i));
        }
    }

    @Test
    void rejeitaAtivacaoSimultaneaEValorInvalido() {
        try (var propriedades = new PropriedadesFalhaTeste()) {
            propriedades.ativar(1);
            propriedades.ativar(2);
            assertThrows(IllegalStateException.class, FalhasDeliberadas::validar);
            System.clearProperty("tpf.falha2");
            System.setProperty("tpf.falha1", "talvez");
            assertThrows(IllegalArgumentException.class, FalhasDeliberadas::validar);
        }
    }
}
