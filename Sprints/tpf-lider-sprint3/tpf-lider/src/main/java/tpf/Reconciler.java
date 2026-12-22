package tpf;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

/** Uma ronda de cada vez; nenhum monitor e mantido durante as subetapas. */
public final class Reconciler implements AutoCloseable {
    @FunctionalInterface
    interface Etapa { void executar() throws Exception; }

    private final long intervaloMs;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private final Etapa[] etapas;
    private final String[] nomes = {"REPARACAO", "EXCESSO", "POSSE", "MANIFESTO"};
    private final BiConsumer<String, Exception> erros;
    private final Object lifecycle = new Object();
    private ScheduledFuture<?> tarefa;
    private int agendamentos;
    private boolean encerrando;
    private Thread rondaAtiva;

    Reconciler(long intervaloMs, Etapa reparar, Etapa excesso, Etapa posse,
               Etapa manifesto, BiConsumer<String, Exception> erros) {
        if (intervaloMs <= 0) throw new IllegalArgumentException("Intervalo invalido");
        this.intervaloMs = intervaloMs;
        this.etapas = new Etapa[]{Objects.requireNonNull(reparar), Objects.requireNonNull(excesso),
                Objects.requireNonNull(posse), Objects.requireNonNull(manifesto)};
        this.erros = Objects.requireNonNull(erros);
    }

    public void iniciar() {
        synchronized (lifecycle) {
            if (encerrando) throw new IllegalStateException("Reconciler encerrado");
            if (tarefa != null) return;
            tarefa = executor.scheduleWithFixedDelay(this::ronda, intervaloMs, intervaloMs,
                    TimeUnit.MILLISECONDS);
            agendamentos++;
        }
    }

    boolean iniciado() {
        synchronized (lifecycle) {
            return tarefa != null && !tarefa.isDone() && !tarefa.isCancelled();
        }
    }

    int agendamentos() {
        synchronized (lifecycle) {
            return agendamentos;
        }
    }

    private boolean deveParar() {
        synchronized (lifecycle) {
            return encerrando || Thread.currentThread().isInterrupted();
        }
    }

    /** true se esta chamada adquiriu a ronda; false se ocupada/encerrada. */
    public boolean ronda() {
        synchronized (lifecycle) {
            if (encerrando || rondaAtiva != null || Thread.currentThread().isInterrupted()) return false;
            rondaAtiva = Thread.currentThread();
        }
        try {
            for (int i = 0; i < etapas.length; i++) {
                if (deveParar()) break;
                try {
                    etapas[i].executar();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception error) {
                    if (deveParar()) break;
                    try { erros.accept(nomes[i], error); }
                    catch (RuntimeException logging) { System.err.println("Reconciler: " + logging); }
                }
            }
            return true;
        } finally {
            synchronized (lifecycle) {
                rondaAtiva = null;
                lifecycle.notifyAll();
            }
        }
    }

    @Override public void close() throws IOException {
        long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        synchronized (lifecycle) {
            if (rondaAtiva == Thread.currentThread())
                throw new IOException("A ronda nao pode esperar pelo proprio encerramento");
            encerrando = true;
            if (tarefa != null) tarefa.cancel(true);
            if (rondaAtiva != null) rondaAtiva.interrupt();
        }
        executor.shutdownNow();
        try {
            synchronized (lifecycle) {
                while (rondaAtiva != null) {
                    long restante = limite - System.nanoTime();
                    if (restante <= 0) throw new IOException("Ronda ainda ativa no encerramento");
                    TimeUnit.NANOSECONDS.timedWait(lifecycle, restante);
                }
            }
            if (!executor.awaitTermination(Math.max(0, limite - System.nanoTime()), TimeUnit.NANOSECONDS))
                throw new IOException("Executor do reconciliador ainda ativo");
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Encerramento do reconciliador interrompido", error);
        }
    }
}
