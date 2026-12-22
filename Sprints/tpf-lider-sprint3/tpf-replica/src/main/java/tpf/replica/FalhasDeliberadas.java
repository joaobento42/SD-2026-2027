package tpf.replica;

final class FalhasDeliberadas {
    private FalhasDeliberadas() { }

    static void validar() {
        ativa(1);
    }

    static boolean ativa(int numero) {
        if (numero < 1 || numero > 6) throw new IllegalArgumentException("Falha desconhecida: " + numero);
        int ativas = 0;
        boolean selecionada = false;
        for (int i = 1; i <= 6; i++) {
            String valor = System.getProperty("tpf.falha" + i);
            if (valor == null) continue;
            if (!valor.equalsIgnoreCase("true") && !valor.equalsIgnoreCase("false"))
                throw new IllegalArgumentException("Valor inválido para tpf.falha" + i + ": " + valor);
            if (Boolean.parseBoolean(valor)) {
                ativas++;
                if (i == numero) selecionada = true;
            }
        }
        if (ativas > 1)
            throw new IllegalStateException("Ative apenas uma falha deliberada por processo.");
        return selecionada;
    }
}
