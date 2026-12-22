package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Journal de roll-forward: os ficheiros preparados permanecem intactos ate ao commit. */
final class CommitRecuperacao {
    static final String MARCADOR = "recuperacao-pendente.txt";
    private static final String MAGIC = "TPF-RECUPERACAO-1";
    private static final List<String> FICHEIROS = List.of("catalogo.txt", "registos.log",
            "manifesto-versao.txt", "desafios.txt", "desafios-usados.txt");
    @FunctionalInterface interface Mover { void mover(Path origem, Path destino) throws IOException; }
    record Dados(Path pasta, long versao, long primeiro, long ultimo, long quantidade, List<String> hashes) {
        Dados { hashes = List.copyOf(hashes); }
        String evento() { return primeiro + ";" + ultimo + ";" + quantidade; }
    }

    private static void escrever(Path destino, byte[] bytes, Mover mover) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), ".recuperacao-", ".tmp");
        try {
            try (FileChannel c = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ByteBuffer b = ByteBuffer.wrap(bytes);
                while (b.hasRemaining()) c.write(b);
                c.force(true);
            }
            mover.mover(tmp, destino);
        } finally { Files.deleteIfExists(tmp); }
    }
    private static void moverAtomico(Path origem, Path destino) throws IOException {
        Files.move(origem, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
    private static String hash(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }
    private static void verificarInterrupcao() throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new IOException("Commit interrompido");
    }

    static Dados preparar(Path base, byte[] catalogo, List<Registo> registos,
                          long versao, Path desafios) throws IOException {
        if (Files.exists(base.resolve(MARCADOR))) throw new IOException("Commit anterior pendente");
        if (versao <= 0 || versao == Long.MAX_VALUE) throw new IOException("Versao sem sucessor");
        ChunkCatalog.validarManifesto(catalogo);
        Path pasta = Files.createTempDirectory(base, "recuperacao-commit-");
        List<byte[]> conteudos = new ArrayList<>();
        conteudos.add(catalogo);
        StringBuilder log = new StringBuilder();
        long lsn = 0;
        for (Registo r : registos) {
            verificarInterrupcao();
            if (r.lsn() != ++lsn || lsn == Long.MAX_VALUE) throw new IOException("LSN nao consecutivo");
            String linha = r.paraLinhaLog();
            // O formato de log existente tem de poder representar o registo sem perda.
            if (linha.indexOf('\n') >= 0 || linha.indexOf('\r') >= 0 || !Registo.daLinhaLog(linha).equals(r))
                throw new IOException("Registo nao representavel no log: " + lsn);
            log.append(linha).append('\n');
        }
        conteudos.add(log.toString().getBytes(StandardCharsets.UTF_8));
        conteudos.add((versao + "\n").getBytes(StandardCharsets.UTF_8));
        Path d = desafios.resolve("desafios.txt");
        conteudos.add(Files.exists(d) ? Files.readAllBytes(d) : new byte[0]);
        // Nova colecao de desafios, com nonces novos, apos perda do disco.
        conteudos.add(new byte[0]);
        List<String> hashes = new ArrayList<>();
        for (int i = 0; i < FICHEIROS.size(); i++) {
            verificarInterrupcao();
            byte[] b = conteudos.get(i);
            escrever(pasta.resolve(FICHEIROS.get(i)), b, CommitRecuperacao::moverAtomico);
            hashes.add(hash(b));
        }
        Dados dados = new Dados(pasta, versao, lsn == 0 ? 0 : 1, lsn, registos.size(), hashes);
        validar(dados);
        verificarInterrupcao();
        String texto = MAGIC + "\n" + pasta.getFileName() + "\n" + versao + ";" + dados.evento()
                + "\n" + String.join("\n", hashes) + "\n";
        escrever(base.resolve(MARCADOR), texto.getBytes(StandardCharsets.UTF_8), CommitRecuperacao::moverAtomico);
        return dados;
    }

    static Dados ler(Path base) throws IOException {
        List<String> l = Files.readAllLines(base.resolve(MARCADOR), StandardCharsets.UTF_8);
        if (l.size() != 3 + FICHEIROS.size() || !MAGIC.equals(l.get(0))
                || !l.get(1).matches("recuperacao-commit-[0-9]+")) throw new IOException("Marcador invalido");
        try {
            String[] p = l.get(2).split(";", -1);
            if (p.length != 4) throw new IllegalArgumentException();
            Dados d = new Dados(base.resolve(l.get(1)), Long.parseLong(p[0]), Long.parseLong(p[1]),
                    Long.parseLong(p[2]), Long.parseLong(p[3]), l.subList(3, l.size()));
            validar(d);
            return d;
        } catch (IllegalArgumentException e) { throw new IOException("Marcador invalido", e); }
    }

    private static List<byte[]> validar(Dados d) throws IOException {
        if (d.versao() <= 0 || d.versao() == Long.MAX_VALUE || d.quantidade() < 0
                || d.ultimo() != d.quantidade() || d.ultimo() == Long.MAX_VALUE
                || d.primeiro() != (d.quantidade() == 0 ? 0 : 1)
                || !Files.isDirectory(d.pasta(), LinkOption.NOFOLLOW_LINKS)) throw new IOException("Metadados de commit invalidos");
        List<byte[]> bytes = new ArrayList<>();
        for (int i = 0; i < FICHEIROS.size(); i++) {
            Path p = d.pasta().resolve(FICHEIROS.get(i));
            if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Preparacao ausente: " + p);
            byte[] b = Files.readAllBytes(p);
            if (!hash(b).equals(d.hashes().get(i))) throw new IOException("Preparacao adulterada: " + p);
            bytes.add(b);
        }
        ChunkCatalog.validarManifesto(bytes.get(0));
        if (!new String(bytes.get(2), StandardCharsets.UTF_8).equals(d.versao() + "\n"))
            throw new IOException("Versao preparada invalida");
        long n = 0;
        try {
            for (String linha : new String(bytes.get(1), StandardCharsets.UTF_8).lines().toList())
                if (Registo.daLinhaLog(linha).lsn() != ++n) throw new IOException("LSN preparado invalido");
        } catch (RuntimeException e) { throw new IOException("Log preparado invalido", e); }
        if (n != d.quantidade()) throw new IOException("Quantidade preparada invalida");
        long seguinte = 1;
        for (var c : new ChunkCatalog(d.pasta()).all().stream()
                .sorted(Comparator.comparingLong(ChunkCatalog.Snapshot::from)).toList()) {
            if (c.from() != seguinte || c.to() == Long.MAX_VALUE) throw new IOException("Catalogo preparado com lacunas");
            seguinte = c.to() + 1;
        }
        if (seguinte - 1 != n) throw new IOException("Catalogo e log preparados divergem");
        return bytes;
    }

    static void instalar(Path base, Dados d) throws IOException { instalar(base, d, CommitRecuperacao::moverAtomico); }
    static void instalar(Path base, Dados d, Mover mover) throws IOException {
        // Validar TODOS os ficheiros antes de substituir o primeiro definitivo.
        List<byte[]> bytes = validar(d);
        for (int i = 0; i < FICHEIROS.size(); i++) {
            verificarInterrupcao();
            Path destino = base.resolve(FICHEIROS.get(i));
            if (!Files.isRegularFile(destino) || !Arrays.equals(Files.readAllBytes(destino), bytes.get(i)))
                escrever(destino, bytes.get(i), mover);
        }
        for (int i = 0; i < FICHEIROS.size(); i++)
            if (!hash(Files.readAllBytes(base.resolve(FICHEIROS.get(i)))).equals(d.hashes().get(i)))
                throw new IOException("Instalacao incompleta");
    }

    static void concluir(Path base) throws IOException {
        // Remover primeiro o marcador: nunca apagar a unica copia necessaria ao roll-forward.
        Dados dados = ler(base);
        Files.delete(base.resolve(MARCADOR));
        try {
            for (String nome : FICHEIROS) Files.deleteIfExists(dados.pasta().resolve(nome));
            Files.deleteIfExists(dados.pasta());
        } catch (IOException erro) {
            System.err.println("Limpeza de preparacao concluida pendente: " + erro);
        }
    }
}
