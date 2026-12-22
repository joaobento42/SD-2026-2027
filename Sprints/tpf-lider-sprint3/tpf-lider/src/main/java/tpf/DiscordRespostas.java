package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Formata resultados independentemente do JDA, para testes sem token ou Discord. */
final class DiscordRespostas {
    private static final int LIMITE_TEXTO = 2000;
    record Resposta(String texto, String nomeAnexo, byte[] anexo) { }
    record EstadoReplica(String id, ReplicaRegistry.State estado, long usados, long quota,
                         long chunks, long versaoManifesto) { }
    record EstadoSistema(boolean recuperacao, int r, int quorum, long versaoManifesto,
                         long total, long duraveis, long abaixoR, long igualR, long acimaR,
                         int reparacoes, List<EstadoReplica> replicas) {
        EstadoSistema { replicas = List.copyOf(replicas); }
    }
    @FunctionalInterface interface Recuperador {
        Recovery.Resultado recuperar(long de, long ate) throws IOException, InterruptedException;
    }
    private DiscordRespostas() { }

    static Resposta erro(String mensagem) {
        return new Resposta("ERRO: " + mensagem, null, null);
    }

    static Resposta executar(long de, long ate, Recuperador recuperador) {
        try {
            if (de < 1 || ate < de) return erro("Intervalo LSN invalido.");
            return recuperacao(de, ate, recuperador.recuperar(de, ate));
        } catch (InterruptedException erro) {
            Thread.currentThread().interrupt();
            return erro("Recuperacao interrompida.");
        } catch (IOException | RuntimeException erro) {
            // Uma excecao operacional nao e um resultado parcial conhecido.
            return erro("Nao foi possivel concluir a operacao de recuperacao ("
                    + erro.getClass().getSimpleName() + ").");
        }
    }

    static Resposta recuperacao(long de, long ate, Recovery.Resultado resultado) {
        String estado = resultado.completo() ? "RECUPERACAO COMPLETA"
                : resultado.registos().isEmpty() ? "RECUPERACAO SEM REGISTOS"
                : "RECUPERACAO INCOMPLETA";
        String resumo = estado + " | LSN " + de + "–" + ate
                + " | Registos: " + resultado.registos().size();
        StringBuilder out = new StringBuilder(resumo).append('\n');
        out.append("Replicas utilizadas: ").append(lista(resultado.replicasUsadas())).append('\n');
        out.append("Falhas de integridade: ").append(lista(resultado.falhasIntegridade())).append('\n');
        List<String> lacunas = resultado.emFalta().stream()
                .map(i -> i.de() == i.ate() ? Long.toString(i.de()) : i.de() + "–" + i.ate()).toList();
        out.append("LSN em falta: ").append(lista(lacunas)).append('\n');
        List<Registo> ordenados = new ArrayList<>(resultado.registos());
        ordenados.sort(Comparator.comparingLong(Registo::lsn));
        for (Registo r : ordenados) {
            out.append("LSN ").append(r.lsn()).append(" | ").append(r.instante()).append(" | ")
                    .append(r.autor()).append(" | ").append(r.canal()).append('\n')
                    .append(r.texto()).append('\n');
        }
        return limitar(out.toString(), resumo + " — resultado integral no anexo.", "recuperacao.txt");
    }

    static Resposta estado(EstadoSistema e) {
        String resumo = e.recuperacao() ? "RECUPERACAO — estado temporario; arquivo indisponivel" : "NORMAL";
        StringBuilder out = new StringBuilder(resumo).append('\n');
        out.append("R: ").append(e.r()).append(" | W: ").append(e.quorum())
                .append(" | Versao do manifesto atribuida: ").append(e.versaoManifesto()).append('\n');
        out.append("Chunks: ").append(e.total()).append(" | SELADO: ").append(e.total() - e.duraveis())
                .append(" | DURAVEL: ").append(e.duraveis()).append('\n');
        out.append("Copias nao MORTAS — abaixo de R: ").append(e.abaixoR())
                .append(" | igual a R: ").append(e.igualR()).append(" | acima de R: ").append(e.acimaR()).append('\n');
        out.append("Reparacoes em curso: ").append(e.reparacoes()).append('\n');
        for (var r : e.replicas()) {
            out.append(r.id()).append(": ").append(r.estado()).append(" | ")
                    .append(r.usados()).append('/').append(r.quota()).append(" bytes | ")
                    .append(r.chunks()).append(" chunks catalogados | manifesto HB: ")
                    .append(r.versaoManifesto()).append('\n');
        }
        return limitar(out.toString(), resumo + " — estado detalhado no anexo.", "estado.txt");
    }

    private static String lista(List<String> itens) {
        return itens.isEmpty() ? "nenhum" : String.join(", ", itens);
    }

    private static Resposta limitar(String integral, String resumo, String nome) {
        if (integral.length() <= LIMITE_TEXTO) return new Resposta(integral, null, null);
        return new Resposta(resumo, nome, integral.getBytes(StandardCharsets.UTF_8));
    }
}
