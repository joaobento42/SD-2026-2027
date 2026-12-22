package tpf;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class ReconcilerTest {
    @Test void executaQuatroEtapasNaOrdem() throws Exception {
        List<String> ordem = new ArrayList<>();
        try (Reconciler r = new Reconciler(5000, () -> ordem.add("reparar"),
                () -> ordem.add("excesso"), () -> ordem.add("posse"),
                () -> ordem.add("manifesto"), (etapa, erro) -> fail(erro))) {
            assertTrue(r.ronda());
            assertEquals(List.of("reparar", "excesso", "posse", "manifesto"), ordem);
        }
    }

    @Test void falhaDeEtapaNaoImpedeAsSeguintes() throws Exception {
        List<String> ordem = new ArrayList<>();
        try (Reconciler r = new Reconciler(5000,
                () -> { ordem.add("reparar"); throw new IOException("falha simulada"); },
                () -> ordem.add("excesso"), () -> ordem.add("posse"),
                () -> ordem.add("manifesto"), (etapa, erro) -> ordem.add("erro:" + etapa))) {
            assertTrue(r.ronda());
            assertEquals(List.of("reparar", "erro:REPARACAO", "excesso", "posse", "manifesto"), ordem);
        }
    }

    @Test void chamadaConcorrenteNaoSobrepoeRondas() throws Exception {
        CountDownLatch entrou = new CountDownLatch(1), sair = new CountDownLatch(1);
        AtomicInteger chamadas = new AtomicInteger();
        ExecutorService e = Executors.newSingleThreadExecutor();
        try (Reconciler r = new Reconciler(5000, () -> {
            chamadas.incrementAndGet(); entrou.countDown(); sair.await();
        }, () -> {}, () -> {}, () -> {}, (etapa, erro) -> fail(erro))) {
            Future<Boolean> f = e.submit(r::ronda);
            assertTrue(entrou.await(3, TimeUnit.SECONDS));
            assertFalse(r.ronda());
            sair.countDown();
            assertTrue(f.get(3, TimeUnit.SECONDS));
            assertEquals(1, chamadas.get());
        } finally {
            sair.countDown(); e.shutdownNow();
            assertTrue(e.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test void interrupcaoLimpaENaoIniciaSubetapaSeguinte() throws Exception {
        CountDownLatch entrou = new CountDownLatch(1), limpo = new CountDownLatch(1);
        AtomicInteger seguintes = new AtomicInteger();
        ExecutorService e = Executors.newSingleThreadExecutor();
        try (Reconciler r = new Reconciler(5000, () -> {
            entrou.countDown();
            try { new CountDownLatch(1).await(); } finally { limpo.countDown(); }
        }, seguintes::incrementAndGet, seguintes::incrementAndGet,
                seguintes::incrementAndGet, (etapa, erro) -> fail(erro))) {
            Future<Boolean> f = e.submit(() -> {
                r.ronda(); return Thread.currentThread().isInterrupted();
            });
            assertTrue(entrou.await(3, TimeUnit.SECONDS));
            r.close();
            assertTrue(f.get(3, TimeUnit.SECONDS));
            assertEquals(0, limpo.getCount());
            assertEquals(0, seguintes.get());
            assertFalse(r.ronda());
            assertThrows(IllegalStateException.class, r::iniciar);
        } finally {
            e.shutdownNow(); assertTrue(e.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test void agendamentoContinuaAposFalhaEFechaExecutor() throws Exception {
        CountDownLatch duasRondas = new CountDownLatch(2);
        AtomicInteger chamadas = new AtomicInteger(), falhas = new AtomicInteger();
        try (Reconciler r = new Reconciler(10, () -> {
            if (chamadas.incrementAndGet() == 1) throw new IOException("falha inicial");
        }, () -> {}, () -> {}, duasRondas::countDown, (etapa, erro) -> falhas.incrementAndGet())) {
            r.iniciar(); r.iniciar(); // idempotente
            assertTrue(duasRondas.await(3, TimeUnit.SECONDS));
            r.close();
            assertTrue(chamadas.get() >= 2);
            assertEquals(1, falhas.get());
            assertFalse(r.ronda());
        }
    }
}
