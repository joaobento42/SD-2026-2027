package tpf;

import java.util.Base64;
import java.util.List;
import java.util.HashSet;
import java.util.Set;

public final class Wire {

    // CONSTANTES

    public static final int CHUNK_MAX_BYTES =
            Integer.getInteger("tpf.chunkMaxBytes", 65536);

    public static final int PAD_BYTES =
            Integer.getInteger("tpf.padBytes", 4096);

    public static final long SELAGEM_MS =
            Long.getLong("tpf.selagemMs", 5000L);

    public static final long RECONCILIACAO_MS =
            Long.getLong("tpf.reconciliacao", 5000L);

    public static final long MANIFESTO_MS =
            Long.getLong("tpf.manifesto", 10000L);

    public static final long ESPERA_MANIFESTO_MS =
            Long.getLong("tpf.esperaManifesto", 10000L);

    public static final int REPARACOES_POR_RONDA =
            Integer.getInteger("tpf.reparacoes", 20);

    public static final int DESAFIOS_POR_CHUNK = 8;

    public static final int DESAFIO_BYTES = 1024;

    public static final int NONCE_POSSE_BYTES = 32;


    // TIPOS DE MENSAGENS

    public record FetchMessage(
            String pedido,
            String chunkId) {
    }

    public record DataMessage(
            String replica,
            String pedido,
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados) {
    }

    public record DeleteMessage(String chunkId) {
    }

    public record ManifestoMessage(
            long versao,
            String chunkId,
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados) {
    }

    public record ManifestoRequestMessage(String pedido) {
    }


    // VALIDACOES COMUNS

    private static void validateChunkId(String chunkId) {
        if (chunkId == null || !chunkId.matches("[a-f0-9]{64}")) {
            throw new IllegalArgumentException("ChunkId invalido");
        }
    }

    private static void validatePedido(String pedido) {
        if (pedido == null || pedido.isBlank() || pedido.contains(";")) {
            throw new IllegalArgumentException("Pedido invalido");
        }
    }

    private static void validateEncryptedFields(
            int versaoChave,
            byte[] salt,
            byte[] nonce,
            byte[] dados) {

        if (versaoChave <= 0) {
            throw new IllegalArgumentException("Versao de chave invalida");
        }

        if (salt == null || salt.length != 32) {
            throw new IllegalArgumentException("Salt invalido");
        }

        if (nonce == null || nonce.length != 12) {
            throw new IllegalArgumentException("Nonce invalido");
        }

        if (dados == null || dados.length < 16) {
            throw new IllegalArgumentException("Dados cifrados invalidos");
        }
    }


    // FETCH

    private static void validateFetch(String pedido, String chunkId) {
        validatePedido(pedido);
        validateChunkId(chunkId);
    }

    public static String encodeFetch(FetchMessage msg) {
        if (msg == null) {
            throw new IllegalArgumentException("Mensagem FETCH nula");
        }

        validateFetch(msg.pedido(), msg.chunkId());

        return "FETCH;" + msg.pedido() + ";" + msg.chunkId();
    }

    public static FetchMessage decodeFetch(String mensagem) {
        if (mensagem == null) {
            throw new IllegalArgumentException("Mensagem FETCH nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 3 || !campos[0].equals("FETCH")) {
            throw new IllegalArgumentException("Formato FETCH invalido");
        }

        validateFetch(campos[1], campos[2]);

        return new FetchMessage(campos[1], campos[2]);
    }


    // DATA

    private static void validateData(DataMessage msg) {
        if (msg == null) {
            throw new IllegalArgumentException("Mensagem DATA nula");
        }

        if (msg.replica() == null || msg.replica().isBlank()
                || msg.replica().contains(";")) {
            throw new IllegalArgumentException("Replica invalida");
        }

        validateFetch(msg.pedido(), msg.chunkId());

        validateEncryptedFields(
                msg.versaoChave(),
                msg.salt(),
                msg.nonce(),
                msg.dados()
        );
    }

    public static String encodeData(DataMessage msg) {
        validateData(msg);

        Base64.Encoder b64 = Base64.getEncoder();

        return "DATA;"
                + msg.replica() + ";"
                + msg.pedido() + ";"
                + msg.chunkId() + ";"
                + msg.versaoChave() + ";"
                + b64.encodeToString(msg.salt()) + ";"
                + b64.encodeToString(msg.nonce()) + ";"
                + b64.encodeToString(msg.dados());
    }

    public static DataMessage decodeData(String mensagem) {
        if (mensagem == null) {
            throw new IllegalArgumentException("Mensagem DATA nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 8 || !campos[0].equals("DATA")) {
            throw new IllegalArgumentException("Formato DATA invalido");
        }

        Base64.Decoder b64 = Base64.getDecoder();

        DataMessage msg = new DataMessage(
                campos[1],
                campos[2],
                campos[3],
                Integer.parseInt(campos[4]),
                b64.decode(campos[5]),
                b64.decode(campos[6]),
                b64.decode(campos[7])
        );

        validateData(msg);

        return msg;
    }


    // DELETE

    private static void validateDelete(DeleteMessage msg) {
        if (msg == null) {
            throw new IllegalArgumentException("Mensagem DELETE nula");
        }

        validateChunkId(msg.chunkId());
    }

    public static String encodeDelete(DeleteMessage msg) {
        validateDelete(msg);

        return "DELETE;" + msg.chunkId();
    }

    public static DeleteMessage decodeDelete(String mensagem) {
        if (mensagem == null) {
            throw new IllegalArgumentException("Mensagem DELETE nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 2 || !campos[0].equals("DELETE")) {
            throw new IllegalArgumentException("Formato DELETE invalido");
        }

        DeleteMessage msg = new DeleteMessage(campos[1]);

        validateDelete(msg);

        return msg;
    }


    // MANIFESTO

    private static void validateManifesto(ManifestoMessage msg) {
        if (msg == null) {
            throw new IllegalArgumentException("Mensagem MANIFESTO nula");
        }

        if (msg.versao() <= 0) {
            throw new IllegalArgumentException("Versao do manifesto invalida");
        }

        validateChunkId(msg.chunkId());

        validateEncryptedFields(
                msg.versaoChave(),
                msg.salt(),
                msg.nonce(),
                msg.dados()
        );
    }

    public static String encodeManifesto(ManifestoMessage msg) {
        validateManifesto(msg);

        Base64.Encoder b64 = Base64.getEncoder();

        return "MANIFESTO;"
                + msg.versao() + ";"
                + msg.chunkId() + ";"
                + msg.versaoChave() + ";"
                + b64.encodeToString(msg.salt()) + ";"
                + b64.encodeToString(msg.nonce()) + ";"
                + b64.encodeToString(msg.dados());
    }

    public static ManifestoMessage decodeManifesto(String mensagem) {
        if (mensagem == null) {
            throw new IllegalArgumentException("Mensagem MANIFESTO nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 7 || !campos[0].equals("MANIFESTO")) {
            throw new IllegalArgumentException("Formato MANIFESTO invalido");
        }

        Base64.Decoder b64 = Base64.getDecoder();

        ManifestoMessage msg = new ManifestoMessage(
                Long.parseLong(campos[1]),
                campos[2],
                Integer.parseInt(campos[3]),
                b64.decode(campos[4]),
                b64.decode(campos[5]),
                b64.decode(campos[6])
        );

        validateManifesto(msg);

        return msg;
    }


    // MANIFESTO?

    private static void validateManifestoRequest(
            ManifestoRequestMessage msg) {

        if (msg == null) {
            throw new IllegalArgumentException("Pedido MANIFESTO nulo");
        }

        validatePedido(msg.pedido());
    }

    public static String encodeManifestoRequest(
            ManifestoRequestMessage msg) {

        validateManifestoRequest(msg);

        return "MANIFESTO?;" + msg.pedido();
    }

    public static ManifestoRequestMessage decodeManifestoRequest(
            String mensagem) {

        if (mensagem == null) {
            throw new IllegalArgumentException("Pedido MANIFESTO nulo");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 2 || !campos[0].equals("MANIFESTO?")) {
            throw new IllegalArgumentException("Formato MANIFESTO? invalido");
        }

        ManifestoRequestMessage msg =
                new ManifestoRequestMessage(campos[1]);

        validateManifestoRequest(msg);

        return msg;
    }

    // INVENTARIO? E INVENTARIO

    public record InventarioRequestMessage(String pedido) {
    }

    public record InventarioMessage(
            String replica,
            String pedido,
            int n,
            List<String> chunkIds) {
    }

    // VALIDACAO DO PEDIDO

    private static void validateInventarioRequest(
            InventarioRequestMessage msg) {

        if (msg == null) {
            throw new IllegalArgumentException(
                    "Pedido INVENTARIO nulo");
        }

        validatePedido(msg.pedido());
    }

    public static String encodeInventarioRequest(
            InventarioRequestMessage msg) {

        validateInventarioRequest(msg);

        return "INVENTARIO?;" + msg.pedido();
    }

    public static InventarioRequestMessage decodeInventarioRequest(
            String mensagem) {

        if (mensagem == null) {
            throw new IllegalArgumentException(
                    "Pedido INVENTARIO nulo");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 2
                || !campos[0].equals("INVENTARIO?")) {

            throw new IllegalArgumentException(
                    "Formato INVENTARIO? invalido");
        }

        InventarioRequestMessage msg =
                new InventarioRequestMessage(campos[1]);

        validateInventarioRequest(msg);

        return msg;
    }

    // VALIDACAO DA RESPOSTA

    private static void validateInventario(
            InventarioMessage msg) {

        if (msg == null) {
            throw new IllegalArgumentException(
                    "Mensagem INVENTARIO nula");
        }

        if (msg.replica() == null
                || msg.replica().isBlank()
                || msg.replica().contains(";")) {

            throw new IllegalArgumentException(
                    "Replica invalida");
        }

        validatePedido(msg.pedido());

        if (msg.n() < 0) {
            throw new IllegalArgumentException(
                    "Quantidade negativa");
        }

        if (msg.chunkIds() == null) {
            throw new IllegalArgumentException(
                    "Lista de chunks nula");
        }

        if (msg.n() != msg.chunkIds().size()) {
            throw new IllegalArgumentException(
                    "Quantidade de chunks incorreta");
        }

        Set<String> vistos = new HashSet<>();

        for (String chunkId : msg.chunkIds()) {

            validateChunkId(chunkId);

            if (!vistos.add(chunkId)) {
                throw new IllegalArgumentException(
                        "ChunkId duplicado");
            }
        }
    }

    public static String encodeInventario(
            InventarioMessage msg) {

        validateInventario(msg);

        return "INVENTARIO;"
                + msg.replica() + ";"
                + msg.pedido() + ";"
                + msg.n() + ";"
                + String.join(",", msg.chunkIds());
    }

    public static InventarioMessage decodeInventario(
            String mensagem) {

        if (mensagem == null) {
            throw new IllegalArgumentException(
                    "Mensagem INVENTARIO nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 5
                || !campos[0].equals("INVENTARIO")) {

            throw new IllegalArgumentException(
                    "Formato INVENTARIO invalido");
        }

        int n = Integer.parseInt(campos[3]);

        List<String> chunkIds;

        if (campos[4].isEmpty()) {
            chunkIds = List.of();
        } else {
            chunkIds = List.of(campos[4].split(",", -1));
        }

        InventarioMessage msg = new InventarioMessage(
                campos[1],
                campos[2],
                n,
                chunkIds
        );

        validateInventario(msg);

        return msg;
    }

    // POSSE? E POSSE

    public record PosseRequestMessage(
            String pedido,
            String chunkId,
            long inicio,
            int comprimento,
            byte[] nonce) {
    }

    public record PosseMessage(
            String replica,
            String pedido,
            String hash) {
    }

    // VALIDACAO DO DESAFIO

    private static void validatePosseRequest(
            PosseRequestMessage msg) {

        if (msg == null) {
            throw new IllegalArgumentException(
                    "Desafio POSSE nulo");
        }

        validatePedido(msg.pedido());
        validateChunkId(msg.chunkId());

        if (msg.inicio() < 0) {
            throw new IllegalArgumentException(
                    "Inicio invalido");
        }

        if (msg.comprimento() <= 0
                || msg.comprimento() > DESAFIO_BYTES) {
            throw new IllegalArgumentException(
                    "Comprimento invalido");
        }

        if (msg.inicio() > Long.MAX_VALUE - msg.comprimento()) {
            throw new IllegalArgumentException(
                    "Overflow no intervalo");
        }

        if (msg.nonce() == null
                || msg.nonce().length != NONCE_POSSE_BYTES) {
            throw new IllegalArgumentException(
                    "Nonce de posse invalido");
        }
    }

    public static String encodePosseRequest(
            PosseRequestMessage msg) {

        validatePosseRequest(msg);

        return "POSSE?;"
                + msg.pedido() + ";"
                + msg.chunkId() + ";"
                + msg.inicio() + ";"
                + msg.comprimento() + ";"
                + Base64.getEncoder()
                .encodeToString(msg.nonce());
    }

    public static PosseRequestMessage decodePosseRequest(
            String mensagem) {

        if (mensagem == null) {
            throw new IllegalArgumentException(
                    "Desafio POSSE nulo");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 6
                || !campos[0].equals("POSSE?")) {
            throw new IllegalArgumentException(
                    "Formato POSSE? invalido");
        }

        PosseRequestMessage msg = new PosseRequestMessage(
                campos[1],
                campos[2],
                Long.parseLong(campos[3]),
                Integer.parseInt(campos[4]),
                Base64.getDecoder().decode(campos[5])
        );

        validatePosseRequest(msg);

        return msg;
    }

    // VALIDACAO DA RESPOSTA

    private static void validatePosse(PosseMessage msg) {

        if (msg == null) {
            throw new IllegalArgumentException(
                    "Mensagem POSSE nula");
        }

        if (msg.replica() == null
                || msg.replica().isBlank()
                || msg.replica().contains(";")) {
            throw new IllegalArgumentException(
                    "Replica invalida");
        }

        validatePedido(msg.pedido());

        if (msg.hash() == null
                || !msg.hash().matches("[a-f0-9]{64}")) {
            throw new IllegalArgumentException(
                    "Hash de posse invalido");
        }
    }

    public static String encodePosse(PosseMessage msg) {

        validatePosse(msg);

        return "POSSE;"
                + msg.replica() + ";"
                + msg.pedido() + ";"
                + msg.hash();
    }

    public static PosseMessage decodePosse(String mensagem) {

        if (mensagem == null) {
            throw new IllegalArgumentException(
                    "Mensagem POSSE nula");
        }

        String[] campos = mensagem.split(";", -1);

        if (campos.length != 4
                || !campos[0].equals("POSSE")) {
            throw new IllegalArgumentException(
                    "Formato POSSE invalido");
        }

        PosseMessage msg = new PosseMessage(
                campos[1],
                campos[2],
                campos[3]
        );

        validatePosse(msg);

        return msg;
    }



    private Wire() {
    }
}