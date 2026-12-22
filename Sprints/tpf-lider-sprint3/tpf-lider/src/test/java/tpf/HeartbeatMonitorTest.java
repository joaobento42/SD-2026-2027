package tpf;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HeartbeatMonitorTest {
    @Test void pongCorrelacionadoEValidade() {
        var m = new HeartbeatMonitor();
        assertTrue(m.iniciar(1, 100, 40));
        m.pong(99, 110, 40);
        assertTrue(m.rtt(110, 40, 60).isEmpty());
        m.pong(1, 120, 40);
        m.pong(1, 130, 40); // duplicado nao renova medicao
        assertEquals(20, m.rtt(179, 40, 60).orElseThrow());
        assertTrue(m.rtt(180, 40, 60).isEmpty());
    }
    @Test void timeoutInvalidaMedicaoAnteriorERejeitaPongAntigo() {
        var m = new HeartbeatMonitor();
        assertTrue(m.iniciar(1, 100, 40));
        m.pong(1, 110, 40);
        assertTrue(m.iniciar(2, 120, 40));
        assertFalse(m.iniciar(3, 130, 40));
        assertEquals(10, m.rtt(159, 40, 100).orElseThrow());
        assertTrue(m.rtt(160, 40, 100).isEmpty());
        m.pong(2, 161, 40);
        assertTrue(m.rtt(161, 40, 100).isEmpty());
        assertTrue(m.iniciar(3, 162, 40));
        m.pong(2, 163, 40);
        m.pong(3, 164, 40);
        assertEquals(2, m.rtt(164, 40, 100).orElseThrow());
    }
    @Test void falhaEnvioENovaSessaoNaoHerdamRtt() {
        var antiga = new HeartbeatMonitor();
        antiga.iniciar(1, 100, 40);
        antiga.pong(1, 110, 40);
        var nova = new HeartbeatMonitor();
        assertTrue(nova.rtt(111, 40, 60).isEmpty());
        nova.iniciar(2, 112, 40);
        nova.pong(1, 113, 40);
        assertTrue(nova.rtt(113, 40, 60).isEmpty());
        antiga.iniciar(3, 115, 40);
        antiga.falhou(3);
        assertTrue(antiga.rtt(116, 40, 60).isEmpty());
    }
}
