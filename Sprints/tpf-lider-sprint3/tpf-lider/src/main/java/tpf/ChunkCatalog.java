package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Durable catalogue. All mutable state stays behind this object's monitor. */
public final class ChunkCatalog {
    private static final class Entry {
        final String id;
        final long from;
        final long to;
        final long size;
        final Set<String> replicas = new LinkedHashSet<>();
        boolean durable;

        Entry(String id, long from, long to, long size) {
            this.id = id;
            this.from = from;
            this.to = to;
            this.size = size;
        }
    }

    public record Snapshot(String id, long from, long to, long size, Set<String> replicas, boolean durable) {
    }

    private final Path file;
    private final Map<String, Entry> entries = new LinkedHashMap<>();

    public ChunkCatalog(Path base) throws IOException {
        file = base.resolve("catalogo.txt");
        load();
    }

    private void load() throws IOException {
        if (!Files.exists(file))
            return;
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (line.isBlank())
                continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 6 || !fields[0].matches("[0-9a-f]{64}"))
                throw new IOException("catalogo.txt inválido");
            Entry entry = new Entry(fields[0], Long.parseLong(fields[1]), Long.parseLong(fields[2]),
                    Long.parseLong(fields[3]));
            if (!fields[4].isBlank())
                entry.replicas.addAll(Arrays.asList(fields[4].split(",")));
            if (!"SELADO".equals(fields[5]) && !"DURAVEL".equals(fields[5]))
                throw new IOException("estado do catálogo inválido");
            entry.durable = "DURAVEL".equals(fields[5]);
            entries.put(entry.id, entry);
        }
    }

    private void save() throws IOException {
        StringBuilder text = new StringBuilder();
        for (Entry entry : entries.values()) {
            text.append(entry.id).append(';').append(entry.from).append(';').append(entry.to).append(';')
                    .append(entry.size).append(';').append(String.join(",", entry.replicas)).append(';')
                    .append(entry.durable ? "DURAVEL" : "SELADO").append('\n');
        }
        AtomicFiles.write(file, text.toString());
    }

    public synchronized void add(String id, long from, long to, long size) throws IOException {
        if (entries.containsKey(id))
            return;
        entries.put(id, new Entry(id, from, to, size));
        save();
    }

    /** @return true only when this ACK changes SELADO to DURAVEL. */
    public synchronized boolean ack(String id, String replica, int quorum) throws IOException {
        Entry entry = entries.get(id);
        if (entry == null)
            return false;
        boolean changed = entry.replicas.add(replica);
        boolean becameDurable = changed && !entry.durable && entry.replicas.size() >= quorum;
        entry.durable |= becameDurable;
        if (changed)
            save();
        return becameDurable;
    }

    public synchronized Snapshot get(String id) {
        Entry entry = entries.get(id);
        return entry == null ? null : snapshot(entry);
    }

    public synchronized List<Snapshot> all() {
        return entries.values().stream().map(ChunkCatalog::snapshot).toList();
    }

    public synchronized long countDurable() {
        return entries.values().stream().filter(entry -> entry.durable).count();
    }

    private static Snapshot snapshot(Entry entry) {
        return new Snapshot(entry.id, entry.from, entry.to, entry.size, Set.copyOf(entry.replicas), entry.durable);
    }
}
