package tpf.replica;

final class ReplicaSettings {
    final long heartbeatMs = Long.getLong("tpf.periodoHbMs", 2_000L);
    final long backoffMinMs = Long.getLong("tpf.backoffMinMs", 1_000L);
    final long backoffMaxMs = Long.getLong("tpf.backoffMaxMs", 30_000L);
}
