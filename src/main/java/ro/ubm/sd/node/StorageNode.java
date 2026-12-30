package ro.ubm.sd.node;

import ro.ubm.sd.common.Discovery;
import ro.ubm.sd.common.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.Writer;
import java.net.BindException;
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
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;


public class StorageNode {
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static String id;
    private static int port = -1;
    private static Discovery discovery;
    private static Election election;
    // folosite doar de coordonator
    private static final FileTable files = new FileTable();
    private static final AtomicInteger next = new AtomicInteger(); // contorul round-robin

    public static void main(String[] args) throws Exception {
        String dir = null;

        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--id" -> id = args[++i];
                    case "--port" -> port = Integer.parseInt(args[++i]);
                    case "--dir" -> dir = args[++i];
                    default -> usage("argument necunoscut: " + args[i]);
                }
            }
        } catch (ArrayIndexOutOfBoundsException | NumberFormatException e) {
            usage("valoare lipsa sau port invalid");
        }
        if (id == null || dir == null || port < 1 || port > 65535) {
            usage("lipsesc argumente obligatorii sau portul nu e intre 1 si 65535");
        }
        if (!Discovery.validId(id)) usage("ID-ul trebuie sa fie n urmat de un numar, de exemplu n1");
        Path folder = Path.of(dir);
        Files.createDirectories(folder);

        ExecutorService pool = Executors.newCachedThreadPool();
        try (ServerSocket server = new ServerSocket(port)) {
            discovery = new Discovery(id, StorageNode::log);
            if (discovery.idInUse()) {
                System.err.println("Eroare: ID-ul " + id + " este folosit de alt nod pornit");
                System.exit(1);
            }
            log("pornit: port TCP " + port + ", director " + dir);
            election = new Election(id, discovery, StorageNode::log);
            discovery.announce(port, election::isLeader);
            discovery.watch(election::onCoordinatorHello, election::onNodeFailed);
            election.startElection("pornire");
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handle(client, folder));
            }
        } catch (BindException e) {
            System.err.println("Eroare: portul " + port + " este ocupat");
            System.exit(1);
        }
    }

    // trateaza o singura comanda si apoi inchide conexiunea
    private static void handle(Socket s, Path dir) {
        try (s;
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            String[] h = Protocol.readHeader(in);
            String ownAddress = s.getLocalAddress().getHostAddress();
            try {
                switch (h[0]) {
                    case "PUT" -> handlePut(h, in, out, dir);
                    case "GET" -> handleGet(h, out, dir);
                    case "DELETE" -> handleDelete(h, out, dir);
                    case "ELECTION" -> {
                        Discovery.idNumber(h[1]); // arunca exceptie daca ID-ul este invalid
                        Protocol.writeHeader(out, "OK");
                        election.onElection(h[1]);
                    }
                    case "COORDINATOR" -> {
                        election.onCoordinator(h[1]);
                        Protocol.writeHeader(out, "ACK");
                    }
                    case "STATUS", "ALLOCATE", "COMMIT", "LOCATE", "LIST", "REMOVE" -> {
                        if (!election.isLeader()) {
                            Protocol.writeHeader(out, "ERROR nu sunt coordonator");
                            return;
                        }
                        switch (h[0]) {
                            case "STATUS" -> handleStatus(out, ownAddress);
                            case "ALLOCATE" -> handleAllocate(h, out, ownAddress);
                            case "COMMIT" -> handleCommit(h, out);
                            case "LOCATE" -> handleLocate(h, out, ownAddress);
                            case "LIST" -> handleList(out);
                            case "REMOVE" -> handleRemove(h, out, dir);
                        }
                    }
                    default -> Protocol.writeHeader(out, "ERROR comanda necunoscuta");
                }
            } catch (IllegalArgumentException | ArrayIndexOutOfBoundsException e) {
                // numar sau UUID invalid, ori campuri lipsa
                Protocol.writeHeader(out, "ERROR cerere invalida");
            }
        } catch (Exception e) {
            log("eroare cu " + s.getRemoteSocketAddress() + ": " + e.getMessage());
        }
    }

    // STATUS  ->  NODE_LIST <cate> + cate un rand <id> <adresa:port> <stare> <tacere ms> <fisiere> <rol>
    private static void handleStatus(DataOutputStream out, String ownAddress) throws IOException {
        List<String> rows = new ArrayList<>();
        // members() contine doar celelalte noduri, deci coordonatorul se adauga separat
        rows.add(id + " " + ownAddress + ":" + port + " ACTIV 0 " + files.count(id) + " COORDONATOR");
        long now = System.currentTimeMillis();
        for (Discovery.Member m : discovery.members().values()) {
            rows.add(m.id() + " " + m.address().getHostAddress() + ":" + m.port() + " " + m.state() + " "
                    + (now - m.lastSeen()) + " " + files.count(m.id()) + " NOD");
        }
        Collections.sort(rows); // ordonare dupa ID
        Protocol.writeHeader(out, "NODE_LIST " + rows.size());
        for (String row : rows) Protocol.writeHeader(out, row);
    }

    // ALLOCATE <dimensiune> <nume>  ->  NODES <id fisier> <nod> <adresa> <port>, sau ERROR <motiv>
    private static void handleAllocate(String[] h, DataOutputStream out, String ownAddress) throws IOException {
        long size = Long.parseLong(h[1]);
        String name = Protocol.rest(h, 2);
        if (name.isBlank() || name.contains("/") || name.contains("\\")) {
            Protocol.writeHeader(out, "ERROR nume invalid");
            return;
        }
        if (size < 0 || size > Protocol.MAX_SIZE) {
            Protocol.writeHeader(out, "ERROR fisierul depaseste 1 GB");
            return;
        }
        UUID fileId = files.reserve(name, size);
        if (fileId == null) {
            Protocol.writeHeader(out, "ERROR numele exista deja sau este in curs de incarcare");
            return;
        }
        String node = pickNode();
        Protocol.writeHeader(out, "NODES " + fileId + " " + node + " " + address(node, ownAddress));
        log("alocat " + name + " -> " + node);
    }

    // round-robin: nodurile ACTIV, in ordinea ID-ului, pe rand; coordonatorul este si el nod de stocare
    private static String pickNode() {
        List<String> active = new ArrayList<>();
        active.add(id);
        for (Discovery.Member m : discovery.members().values()) {
            if (m.state() == Discovery.State.ACTIV) active.add(m.id());
        }
        Collections.sort(active);
        return active.get(Math.floorMod(next.getAndIncrement(), active.size()));
    }

    // intoarce "<adresa> <port>"; members() nu contine coordonatorul
    private static String address(String node, String ownAddress) {
        if (node.equals(id)) return ownAddress + " " + port;
        Discovery.Member m = discovery.members().get(node);
        return m.address().getHostAddress() + " " + m.port();
    }

    // COMMIT <id fisier> <nod> <sha256>  ->  OK sau ERROR <motiv>
    private static void handleCommit(String[] h, DataOutputStream out) throws IOException {
        boolean ok = files.commit(UUID.fromString(h[1]), h[2], h[3]);
        Protocol.writeHeader(out, ok ? "OK" : "ERROR fisier necunoscut");
    }

    // LOCATE <nume>  ->  LOCATIONS <id fisier> <nod> <adresa> <port>, NOT_FOUND sau ERROR <motiv>
    private static void handleLocate(String[] h, DataOutputStream out, String ownAddress) throws IOException {
        FileTable.Entry e = files.find(Protocol.rest(h, 1));
        if (e == null) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        Discovery.Member m = discovery.members().get(e.node());
        if (m != null && m.state() == Discovery.State.CAZUT) {
            Protocol.writeHeader(out, "ERROR fisierul este pe " + e.node() + ", care este CAZUT");
            return;
        }
        Protocol.writeHeader(out, "LOCATIONS " + e.id() + " " + e.node() + " " + address(e.node(), ownAddress));
    }

    // LIST  ->  FILES <cate> + cate un rand <id fisier> <dimensiune> <nod> <nume>
    private static void handleList(DataOutputStream out) throws IOException {
        List<FileTable.Entry> list = files.list();
        Protocol.writeHeader(out, "FILES " + list.size());
        for (FileTable.Entry e : list) {
            Protocol.writeHeader(out, e.id() + " " + e.size() + " " + e.node() + " " + e.name());
        }
    }

    // REMOVE <nume>  ->  REMOVED <nod> <STERS sau CAZUT>, NOT_FOUND sau ERROR <motiv>
    private static void handleRemove(String[] h, DataOutputStream out, Path dir) throws IOException {
        FileTable.Entry e = files.find(Protocol.rest(h, 1));
        if (e == null) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        Discovery.Member m = discovery.members().get(e.node()); // null daca fisierul este pe coordonator
        boolean down = m != null && m.state() == Discovery.State.CAZUT;
        try {
            if (m == null) {
                deleteLocal(e.id(), dir);
            } else if (!down) {
                String[] r = Protocol.ask(m.address().getHostAddress(), m.port(), "DELETE " + e.id(), Protocol.TIMEOUT_MS);
                // NOT_FOUND inseamna ca fisierul a fost deja sters de pe nod
                if (!r[0].equals("DELETED") && !r[0].equals("NOT_FOUND")) throw new IOException(Protocol.rest(r, 0));
            }
        } catch (IOException ex) {
            log("stergere esuata pentru " + e.name() + " pe " + e.node() + ": " + ex.getMessage());
            Protocol.writeHeader(out, "ERROR stergerea de pe " + e.node() + " a esuat, incearca din nou");
            return;
        }
        files.remove(e); // abia dupa stergerea de pe nod, ca o stergere esuata sa poata fi repetata
        log("sters " + e.name() + (down ? " doar din tabela, " + e.node() + " este CAZUT" : " de pe " + e.node()));
        Protocol.writeHeader(out, "REMOVED " + e.node() + (down ? " CAZUT" : " STERS"));
    }

    // DELETE <id fisier>  ->  DELETED sau NOT_FOUND
    private static void handleDelete(String[] h, DataOutputStream out, Path dir) throws IOException {
        UUID fileId = UUID.fromString(h[1]);
        boolean found = deleteLocal(fileId, dir);
        if (found) log("sters de pe disc " + fileId);
        Protocol.writeHeader(out, found ? "DELETED" : "NOT_FOUND");
    }

    // .meta se sterge primul: un .meta ramas singur ar indica un fisier care nu mai exista
    private static boolean deleteLocal(UUID fileId, Path dir) throws IOException {
        Files.deleteIfExists(dir.resolve(fileId + ".meta"));
        return Files.deleteIfExists(dir.resolve(fileId.toString()));
    }

    // PUT <id> <dimensiune> <sha256> <nume> + octeti  ->  STORED <sha256> sau ERROR <motiv>
    private static void handlePut(String[] h, DataInputStream in, DataOutputStream out, Path dir) throws IOException {
        UUID fileId = UUID.fromString(h[1]);
        long size = Long.parseLong(h[2]);
        String expected = h[3];
        String name = Protocol.rest(h, 4);
        Path file = dir.resolve(fileId.toString());
        Path meta = dir.resolve(fileId + ".meta");
        Path tmp = dir.resolve(fileId + ".part");
        try {
            String actual = Protocol.receiveBytes(in, size, tmp);
            if (!actual.equals(expected)) {
                Protocol.writeHeader(out, "ERROR checksum diferit");
                return;
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp); // ramane doar daca transferul a esuat
        }
        writeMeta(meta, fileId, name, size, expected);

        boolean accepted;
        try {
            accepted = commit(fileId, expected);
        } catch (IOException e) {
            // COMMIT poate fi inregistrat chiar daca raspunsul s-a pierdut, deci fisierul nu se sterge
            log("COMMIT fara raspuns pentru " + name + ": " + e.getMessage());
            Protocol.writeHeader(out, "ERROR coordonatorul nu a confirmat fisierul");
            return;
        }
        if (!accepted) {
            deleteLocal(fileId, dir);
            Protocol.writeHeader(out, "ERROR coordonatorul a refuzat fisierul");
            return;
        }
        log("primit " + name + " (" + size + " octeti), ID " + fileId);
        Protocol.writeHeader(out, "STORED " + expected);
    }

    // anunta coordonatorul ca fisierul este salvat; intoarce false daca acesta il refuza
    private static boolean commit(UUID fileId, String checksum) throws IOException {
        if (election.isLeader()) return files.commit(fileId, id, checksum);
        String leader = election.leader();
        Discovery.Member m = leader == null ? null : discovery.members().get(leader);
        if (m == null) throw new IOException("niciun coordonator cunoscut");
        String[] h = Protocol.ask(m.address().getHostAddress(), m.port(),
                "COMMIT " + fileId + " " + id + " " + checksum, Protocol.TIMEOUT_MS);
        return h[0].equals("OK");
    }

    // fisierul .meta contine datele din care se poate reface tabela coordonatorului (Etapa 6)
    private static void writeMeta(Path meta, UUID fileId, String name, long size, String checksum) throws IOException {
        Properties p = new Properties();
        p.setProperty("id", fileId.toString());
        p.setProperty("nume", name);
        p.setProperty("dimensiune", Long.toString(size));
        p.setProperty("checksum", checksum);
        try (Writer w = Files.newBufferedWriter(meta)) {
            p.store(w, null);
        }
    }

    // GET <id>  ->  FILE <dimensiune> <sha256> + octeti, sau NOT_FOUND
    private static void handleGet(String[] h, DataOutputStream out, Path dir) throws IOException {
        UUID fileId = UUID.fromString(h[1]);
        Path file = dir.resolve(fileId.toString());
        Path meta = dir.resolve(fileId + ".meta");
        if (!Files.isRegularFile(file) || !Files.isRegularFile(meta)) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        Properties p = new Properties();
        try (Reader r = Files.newBufferedReader(meta)) {
            p.load(r);
        }
        // checksum-ul de la incarcare: daca fisierul s-a stricat pe disc, clientul observa diferenta
        Protocol.writeHeader(out, "FILE " + Files.size(file) + " " + p.getProperty("checksum"));
        try (InputStream data = Files.newInputStream(file)) {
            data.transferTo(out); // copiaza pe bucati, nu incarca tot fisierul in memorie
        }
        out.flush();
        log("trimis " + p.getProperty("nume"));
    }

    private static void log(String msg) {
        System.out.printf("%s [%s] %s%n", LocalTime.now().format(TIME), id, msg);
    }

    private static void usage(String eroare){
        System.err.println("Eroare: " + eroare);
        System.err.println("Utilizare: StorageNode --id n1 --port 7001 --dir data/n1");
        System.exit(1);
    }
}
