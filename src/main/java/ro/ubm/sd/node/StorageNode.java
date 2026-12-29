package ro.ubm.sd.node;

import ro.ubm.sd.common.Discovery;
import ro.ubm.sd.common.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;


public class StorageNode {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static String id;
    private static int port = -1;
    private static boolean coordinator = false;
    private static Discovery discovery;

    public static void main(String[] args) throws Exception {
        String dir = null;

        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--id" -> id = args[++i];
                    case "--port" -> port = Integer.parseInt(args[++i]);
                    case "--dir" -> dir = args[++i];
                    case "--coordinator" -> coordinator = true;
                    default -> usage("argument necunoscut: " + args[i]);
                }
            }
        } catch (ArrayIndexOutOfBoundsException | NumberFormatException e) {
            usage("valoare lipsa sau port invalid");
        }
        if (id == null || dir == null || port < 1 || port > 65535) {
            usage("lipsesc argumente obligatorii sau portul nu e intre 1 si 65535");
        }
        Path folder = Path.of(dir);
        Files.createDirectories(folder);
        String rol = coordinator ? "coordonator" : "nod de stocare";

        ExecutorService pool = Executors.newFixedThreadPool(8);
        try (ServerSocket server = new ServerSocket(port)) {
            log("pornit: port TCP " + port + ", director " + dir + ", rol: " + rol);
            discovery = new Discovery(id, StorageNode::log);
            discovery.announce(port, coordinator);
            discovery.watch();
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handle(client, folder));
            }
        }
    }

    // trateaza o singura comanda (PUT, GET sau STATUS), apoi inchide conexiunea
    private static void handle(Socket s, Path dir) {
        try (s;
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            String[] h = Protocol.readHeader(in);
            if (h[0].equals("STATUS")) {
                handleStatus(out, s.getLocalAddress().getHostAddress());
                return;
            }
            if (h.length < 2 || badName(h[1])) {
                Protocol.writeHeader(out, "ERROR nume invalid");
                return;
            }
            switch (h[0]) {
                case "PUT" -> handlePut(h, in, out, dir);
                case "GET" -> handleGet(h, out, dir);
                default -> Protocol.writeHeader(out, "ERROR comanda necunoscuta");
            }
        } catch (Exception e) {
            log("eroare cu " + s.getRemoteSocketAddress() + ": " + e.getMessage());
        }
    }

    // STATUS  ->  NODE_LIST <cate> + cate un rand <id> <adresa:port> <stare> <tacere ms> <rol>, sau ERROR
    private static void handleStatus(DataOutputStream out, String ownAddress) throws IOException {
        if (!coordinator) {
            Protocol.writeHeader(out, "ERROR nu sunt coordonator");
            return;
        }
        List<String> rows = new ArrayList<>();
        // members() contine doar celelalte noduri, deci coordonatorul se adauga separat
        rows.add(id + " " + ownAddress + ":" + port + " ACTIV 0 COORDONATOR");
        long now = System.currentTimeMillis();
        for (Discovery.Member m : discovery.members().values()) {
            rows.add(m.id() + " " + m.address().getHostAddress() + ":" + m.port() + " " + m.state() + " "
                    + (now - m.lastSeen()) + " " + (m.coordinator() ? "COORDONATOR" : "NOD"));
        }
        Collections.sort(rows); // ordonare dupa ID
        Protocol.writeHeader(out, "NODE_LIST " + rows.size());
        for (String row : rows) Protocol.writeHeader(out, row);
    }

    // respinge numele care ies din directorul nodului (../) si fisierele temporare .part
    private static boolean badName(String name) {
        return name.contains("/") || name.contains("\\") || name.contains("..") || name.endsWith(".part");
    }

    // PUT <nume> <dimensiune> <sha256> + octeti
    private static void handlePut(String[] h, DataInputStream in, DataOutputStream out, Path dir) throws IOException {
        String name = h[1];
        long size = Long.parseLong(h[2]);
        String expected = h[3];
        Path tmp = dir.resolve(name + ".part");
        String actual = Protocol.receiveBytes(in, size, tmp);
        if (!actual.equals(expected)) {
            Files.deleteIfExists(tmp);
            Protocol.writeHeader(out, "ERROR checksum diferit");
            return;
        }
        Files.move(tmp, dir.resolve(name), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        Protocol.writeHeader(out, "STORED " + actual);
        log("primit " + name + " (" + size + " octeti)");
    }

    // GET <nume>  ->  FILE <dimensiune> <sha256> + octeti, sau NOT_FOUND
    private static void handleGet(String[] h, DataOutputStream out, Path dir) throws IOException {
        Path file = dir.resolve(h[1]);
        if (!Files.isRegularFile(file)) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        Protocol.writeHeader(out, "FILE " + Files.size(file) + " " + Protocol.checksum(file));
        try (InputStream data = Files.newInputStream(file)) {
            data.transferTo(out); // copiaza pe bucati, nu incarca tot fisierul in memorie
        }
        out.flush();
        log("trimis " + h[1]);
    }

    private static void log(String msg) {
        System.out.printf("%s [%s] %s%n", LocalTime.now().format(TIME), id, msg);
    }

    private static void usage(String eroare){
        System.err.println("Eroare: " + eroare);
        System.err.println("Utilizare: StorageNode --id n1 --port 7001 --dir data/n1 [--coordinator]");
        System.exit(1);
    }
}
