package tpf.replica;

final class PropriedadesFalhaTeste implements AutoCloseable {
    private final String[] anteriores = new String[6];

    PropriedadesFalhaTeste() {
        for (int i = 1; i <= 6; i++) {
            String chave = "tpf.falha" + i;
            anteriores[i - 1] = System.getProperty(chave);
            System.clearProperty(chave);
        }
    }

    void ativar(int numero) {
        System.setProperty("tpf.falha" + numero, "true");
    }

    @Override
    public void close() {
        for (int i = 1; i <= 6; i++) {
            String chave = "tpf.falha" + i;
            if (anteriores[i - 1] == null) System.clearProperty(chave);
            else System.setProperty(chave, anteriores[i - 1]);
        }
    }
}
