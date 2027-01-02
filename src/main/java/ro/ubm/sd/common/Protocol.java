package ro.ubm.sd.common;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;

/**
 * Metode comune pentru nod si client: conectarea, antetul mesajelor TCP, primirea exacta
 * a octetilor unui fisier si checksum-ul SHA-256.
 * Campurile antetului sunt separate prin spatiu. Numele fisierului poate contine spatii,
 * deci este mereu ultimul camp si se citeste cu rest().
 */
public class Protocol {
    public static final long MAX_SIZE = 1024L * 1024 * 1024; // 1 GB (cerinte.md)
    public static final int TIMEOUT_MS = Config.number("raspuns.ms");           // conectare si raspunsuri scurte
    public static final int TRANSFER_TIMEOUT_MS = Config.number("transfer.ms"); // si pentru cererile care asteapta un al treilea proces

    // readTimeoutMs este timpul maxim de asteptare la o citire, nu durata intregului transfer
    public static Socket connect(String host, int port, int readTimeoutMs) throws IOException {
        Socket s = new Socket();
        try {
            s.connect(new InetSocketAddress(host, port), Math.min(TIMEOUT_MS, readTimeoutMs));
            s.setSoTimeout(readTimeoutMs);
            return s;
        } catch (IOException e) {
            s.close();
            throw e;
        }
    }

    // trimite o cerere fara continut si intoarce antetul raspunsului
    public static String[] ask(String host, int port, String request, int readTimeoutMs) throws IOException {
        try (Socket s = connect(host, port, readTimeoutMs);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            writeHeader(out, request);
            return readHeader(in);
        }
    }

    // writeUTF scrie lungimea inaintea textului, deci se stie unde se termina antetul
    public static void writeHeader(DataOutputStream out, String header) throws IOException {
        out.writeUTF(header);
        out.flush();
    }

    public static String[] readHeader(DataInputStream in) throws IOException {
        return in.readUTF().split(" ", -1); // -1 pastreaza si spatiile de la sfarsitul numelui
    }

    // reface textul care incepe la campul from, cu tot cu spatii
    public static String rest(String[] header, int from) {
        return String.join(" ", Arrays.copyOfRange(header, from, header.length));
    }

    // salveaza exact size octeti in target si intoarce checksum-ul SHA-256
    public static String receiveBytes(InputStream in, long size, Path target) throws IOException {
        MessageDigest sha = sha256();
        byte[] buffer = new byte[64 * 1024];
        long remaining = size;
        try (OutputStream out = Files.newOutputStream(target)) {
            while (remaining > 0) {
                // nu citi peste sfarsitul fisierului
                int n = in.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                if (n < 0) throw new EOFException("conexiune inchisa dupa "
                        + (size - remaining) + " din " + size + " octeti");
                out.write(buffer, 0, n);
                sha.update(buffer, 0, n);
                remaining -= n;
            }
        }
        return HexFormat.of().formatHex(sha.digest());
    }

    public static String checksum(Path file) throws IOException {
        MessageDigest sha = sha256();
        byte[] buffer = new byte[64 * 1024];
        try (InputStream in = Files.newInputStream(file)) {
            int n;
            while ((n = in.read(buffer)) > 0) sha.update(buffer, 0, n);
        }
        return HexFormat.of().formatHex(sha.digest());
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
