package tpf;

import java.io.IOException;
import java.util.Objects;

/** Uma recuperacao terminou normalmente, mas existem LSN indisponiveis. */
public final class RecuperacaoIncompletaException extends IOException {
    private static final long serialVersionUID = 1L;
    private final Recovery.Resultado resultado;

    public RecuperacaoIncompletaException(Recovery.Resultado resultado) {
        super("Recuperacao incompleta: LSN em falta "
                + Objects.requireNonNull(resultado).emFalta());
        if (resultado.completo()) {
            throw new IllegalArgumentException("O resultado esta completo");
        }
        this.resultado = resultado;
    }

    public Recovery.Resultado resultado() {
        return resultado;
    }
}
