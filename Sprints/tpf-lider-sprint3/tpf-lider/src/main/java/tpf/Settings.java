package tpf;

/** Centralized, overridable Sprint 3 configuration (-Dtpf.*). */
public record Settings(int port, long hbMs, long suspeitaMs, long mortaMs, long tokenValidadeMs, int replicationFactor,
        int writeMinimum, long ackTimeoutMs, int maxRounds, long marginBytes, double alfa, long backoffMinMs,
        long backoffMaxMs) {
    public static Settings load() {
        return new Settings(Integer.getInteger("tpf.porto", 8765), Long.getLong("tpf.periodoHbMs", 2000L),
                Long.getLong("tpf.suspeitaMs", 6000L), Long.getLong("tpf.mortaMs", 10000L),
                Long.getLong("tpf.tokenValidadeMs", 600000L), Integer.getInteger("tpf.r", 3),
                Integer.getInteger("tpf.wMin", 2), Long.getLong("tpf.ackTimeoutMs", 4000L),
                Integer.getInteger("tpf.maxRondas", 3), Long.getLong("tpf.margemBytes", 65536L),
                Double.parseDouble(System.getProperty("tpf.alfa", "1.0")), Long.getLong("tpf.backoffMinMs", 1000L),
                Long.getLong("tpf.backoffMaxMs", 30000L));
    }

    public int quorum() {
        return Math.max(writeMinimum, replicationFactor / 2 + 1);
    }
}
