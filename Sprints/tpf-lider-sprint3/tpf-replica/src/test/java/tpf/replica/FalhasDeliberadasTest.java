package tpf.replica;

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
    void rejeitaAtivacaoSimultanea() {
        try (var propriedades = new PropriedadesFalhaTeste()) {
            propriedades.ativar(3);
            propriedades.ativar(6);
            assertThrows(IllegalStateException.class, FalhasDeliberadas::validar);
        }
    }
}
