package tpf;

import java.util.*;
import java.util.function.LongSupplier;

/** Uma janela por arranque: MANIFESTO nao inclui o identificador do pedido. */
final class RecolhaManifestos {
    record Sessao(String replica, long id) {}
    record Candidato(String replica, long sessao, long versao, byte[] catalogo) {
        Candidato { catalogo = catalogo.clone(); }
        @Override public byte[] catalogo() { return catalogo.clone(); }
    }

    private final String pedido = UUID.randomUUID().toString();
    private final LongSupplier relogio;
    private final long limite;
    private final Set<Sessao> tentadas = new HashSet<>();
    private final Set<Sessao> solicitadas = new HashSet<>();
    private final Map<Sessao, Candidato> candidatos = new HashMap<>();
    private boolean fechada;
    private Candidato selecionado;
    private Candidato primeiroCandidato;

    RecolhaManifestos(long duracaoNanos, LongSupplier relogio) {
        if (duracaoNanos <= 0) throw new IllegalArgumentException("Janela invalida");
        this.relogio = Objects.requireNonNull(relogio);
        this.limite = relogio.getAsLong() + duracaoNanos;
    }

    String pedido() { return pedido; }
    synchronized boolean aberta() { return !fechada && relogio.getAsLong() - limite < 0; }
    synchronized boolean fechada() { return fechada; }

    synchronized boolean solicitar(String replica, long sessao) {
        Sessao s = new Sessao(replica, sessao);
        if (!aberta() || sessao <= 0 || !tentadas.add(s)) return false;
        solicitadas.add(s);
        return true;
    }

    synchronized void falhaEnvio(String replica, long sessao) {
        Sessao s = new Sessao(replica, sessao);
        if (fechada) return;
        solicitadas.remove(s);
        candidatos.remove(s);
        // Sem reenviar nesta sessao: uma falha de envio pode ser ambigua.
    }

    synchronized boolean elegivel(String replica, long sessao) {
        return aberta() && solicitadas.contains(new Sessao(replica, sessao));
    }

    // Invocado apos verificacao criptografica e revalidacao da sessao no registry.
    synchronized boolean aceitar(String replica, long sessao, long versao, byte[] catalogo) {
        if (!elegivel(replica, sessao)) return false;
        Sessao s = new Sessao(replica, sessao);
        Candidato anterior = candidatos.get(s);
        if (anterior != null && anterior.versao() >= versao) return false;
        Candidato candidato = new Candidato(replica, sessao, versao, catalogo);
        candidatos.put(s, candidato);
        if (primeiroCandidato == null) primeiroCandidato = candidato;
        return true;
    }

    // O chamador captura as sessoes atuais sob o monitor do registry.
    synchronized boolean terminar(Map<String, Long> sessoesAtivas) {
        if (fechada || aberta()) return false;
        if (FalhasDeliberadas.ativa(5)) {
            selecionado = primeiroCandidato != null
                    && Objects.equals(sessoesAtivas.get(primeiroCandidato.replica()), primeiroCandidato.sessao())
                    ? primeiroCandidato : null;
        } else {
            selecionado = candidatos.values().stream()
                    .filter(c -> Objects.equals(sessoesAtivas.get(c.replica()), c.sessao()))
                    .max(Comparator.comparingLong(Candidato::versao)
                            .thenComparing(Candidato::replica)).orElse(null);
        }
        fechada = true;
        solicitadas.clear();
        candidatos.clear();
        return true;
    }

    synchronized Optional<Candidato> selecionado() {
        return Optional.ofNullable(selecionado);
    }
}
