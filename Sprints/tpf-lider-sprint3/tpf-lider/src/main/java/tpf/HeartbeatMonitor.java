package tpf;

import java.util.OptionalLong;

/** Uma instancia por sessao WebSocket; tempos monotonicos em nanossegundos. */
final class HeartbeatMonitor {
    private long pedido;
    private long enviadoEm;
    private boolean pendente;
    private long rtt;
    private long medidoEm;
    private boolean medido;

    synchronized boolean iniciar(long id, long agora, long timeout) {
        expirar(agora, timeout);
        if (pendente) return false;
        pedido = id;
        enviadoEm = agora;
        pendente = true;
        return true;
    }

    synchronized void pong(long id, long agora, long timeout) {
        expirar(agora, timeout);
        if (!pendente || pedido != id) return;
        long duracao = agora - enviadoEm;
        if (duracao < 0) return;
        pendente = false;
        rtt = duracao;
        medidoEm = agora;
        medido = true;
    }

    synchronized void falhou(long id) {
        if (pendente && pedido == id) {
            pendente = false;
            medido = false;
        }
    }

    private void expirar(long agora, long timeout) {
        if (pendente && agora - enviadoEm >= timeout) {
            pendente = false;
            medido = false;
        }
    }

    synchronized OptionalLong rtt(long agora, long timeout, long validade) {
        expirar(agora, timeout);
        if (!medido || agora - medidoEm >= validade) return OptionalLong.empty();
        return OptionalLong.of(rtt);
    }
}
