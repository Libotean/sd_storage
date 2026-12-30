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
                    case "REPLICATE" -> handleReplicate(h, in, out, dir);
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
                    case "STATUS", "ALLOCATE", "ABORT", "COMMIT", "LOCATE", "LIST", "REMOVE" -> {
                        if (!election.isLeader()) {
                            Protocol.writeHeader(out, "ERROR nu sunt coordonator");
                            return;
                        }
                        switch (h[0]) {
                            case "STATUS" -> handleStatus(out, ownAddress);
                            case "ALLOCATE" -> handleAllocate(h, out, ownAddress);
                            case "ABORT" -> handleAbort(h, out);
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

    // ALLOCATE <dimensiune> <nume>  ->  NODES <id fisier> <nod> <adresa> <port> <nodul copiei>, sau ERROR <motiv>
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
        List<String> active = activeNodes();
        if (active.size() < 2) {
            Protocol.writeHeader(out, "ERROR sunt necesare doua noduri ACTIV pentru cele doua copii");
            return;
        }
        UUID fileId = files.reserve(name, size);
        if (fileId == null) {
            Protocol.writeHeader(out, "ERROR numele exista deja sau este in curs de incarcare");
            return;
        }
        // round-robin: nodul la rand si urmatorul din lista, deci doua noduri distincte
        int turn = Math.floorMod(next.getAndIncrement(), active.size());
        String first = active.get(turn);
        String second = active.get((turn + 1) % active.size());
        Protocol.writeHeader(out, "NODES " + fileId + " " + first + " " + address(first, ownAddress) + " " + second);
        log("alocat " + name + " -> " + first + ", " + second);
    }

    // nodurile ACTIV, in ordinea ID-ului; coordonatorul este si el nod de stocare
    private static List<String> activeNodes() {
        List<String> active = new ArrayList<>();
        active.add(id);
        for (Discovery.Member m : discovery.members().values()) {
            if (m.state() == Discovery.State.ACTIV) active.add(m.id());
        }
        Collections.sort(active);
        return active;
    }

    // intoarce "<adresa> <port>"; members() nu contine coordonatorul
    private static String address(String node, String ownAddress) {
        if (node.equals(id)) return ownAddress + " " + port;
        Discovery.Member m = discovery.members().get(node);
        return m.address().getHostAddress() + " " + m.port();
    }

    // ABORT <id fisier>  ->  OK sau ERROR <motiv>
    private static void handleAbort(String[] h, DataOutputStream out) throws IOException {
        boolean ok = files.abort(UUID.fromString(h[1]));
        Protocol.writeHeader(out, ok ? "OK" : "ERROR fisier deja stocat sau necunoscut");
    }

    // COMMIT <id fisier> <nod> <nodul copiei> <sha256>  ->  OK sau ERROR <motiv>
    private static void handleCommit(String[] h, DataOutputStream out) throws IOException {
        boolean ok = files.commit(UUID.fromString(h[1]), List.of(h[2], h[3]), h[4]);
        Protocol.writeHeader(out, ok ? "OK" : "ERROR fisier necunoscut");
    }

    // LOCATE <nume>  ->  LOCATIONS <id fisier> + <nod> <adresa> <port> pentru fiecare copie, NOT_FOUND sau ERROR <motiv>
    private static void handleLocate(String[] h, DataOutputStream out, String ownAddress) throws IOException {
        FileTable.Entry e = files.find(Protocol.rest(h, 1));
        if (e == null) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        String active = "";
        String suspect = ""; // un nod SUSPECT se incearca ultimul
        for (String node : e.nodes()) {
            Discovery.State state = state(node);
            if (state == Discovery.State.CAZUT) continue;
            String location = " " + node + " " + address(node, ownAddress);
            if (state == Discovery.State.ACTIV) active += location;
            else suspect += location;
        }
        if (active.isEmpty() && suspect.isEmpty()) {
            Protocol.writeHeader(out, "ERROR ambele noduri cu fisierul sunt CAZUT: " + String.join(", ", e.nodes()));
            return;
        }
        Protocol.writeHeader(out, "LOCATIONS " + e.id() + active + suspect);
    }

    // members() nu contine coordonatorul, care este mereu ACTIV pentru el insusi
    private static Discovery.State state(String node) {
        return node.equals(id) ? Discovery.State.ACTIV : discovery.members().get(node).state();
    }

    // LIST  ->  FILES <cate> + cate un rand <id fisier> <dimensiune> <noduri> <nume>; nodurile sunt despartite prin virgula
    private static void handleList(DataOutputStream out) throws IOException {
        List<FileTable.Entry> list = files.list();
        Protocol.writeHeader(out, "FILES " + list.size());
        for (FileTable.Entry e : list) {
            Protocol.writeHeader(out, e.id() + " " + e.size() + " " + String.join(",", e.nodes()) + " " + e.name());
        }
    }

    // REMOVE <nume>  ->  REMOVED + <nod> <STERS sau CAZUT> pentru fiecare copie, NOT_FOUND sau ERROR <motiv>
    private static void handleRemove(String[] h, DataOutputStream out, Path dir) throws IOException {
        FileTable.Entry e = files.find(Protocol.rest(h, 1));
        if (e == null) {
            Protocol.writeHeader(out, "NOT_FOUND");
            return;
        }
        String result = "";
        for (String node : e.nodes()) {
            if (state(node) == Discovery.State.CAZUT) {
                result += " " + node + " CAZUT";
                continue;
            }
            try {
                deleteFrom(node, e.id(), dir);
            } catch (IOException ex) {
                log("stergere esuata pentru " + e.name() + " pe " + node + ": " + ex.getMessage());
                Protocol.writeHeader(out, "ERROR stergerea de pe " + node + " a esuat, incearca din nou");
                return;
            }
            result += " " + node + " STERS";
        }
        files.remove(e); // abia dupa stergerea de pe noduri, ca o stergere esuata sa poata fi repetata
        log("sters " + e.name() + ":" + result);
        Protocol.writeHeader(out, "REMOVED" + result);
    }

    // sterge copia de pe nodul dat, care poate fi chiar nodul curent
    private static void deleteFrom(String node, UUID fileId, Path dir) throws IOException {
        if (node.equals(id)) {
            deleteLocal(fileId, dir);
            return;
        }
        Discovery.Member m = discovery.members().get(node);
        String[] r = Protocol.ask(m.address().getHostAddress(), m.port(), "DELETE " + fileId, Protocol.TIMEOUT_MS);
        // NOT_FOUND inseamna ca fisierul a fost deja sters de pe nod
        if (!r[0].equals("DELETED") && !r[0].equals("NOT_FOUND")) throw new IOException(Protocol.rest(r, 0));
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

    // PUT <id> <dimensiune> <sha256> <nodul copiei> <nume> + octeti  ->  STORED <sha256> sau ERROR <motiv>
    private static void handlePut(String[] h, DataInputStream in, DataOutputStream out, Path dir) throws IOException {
        UUID fileId = UUID.fromString(h[1]);
        long size = Long.parseLong(h[2]);
        String checksum = h[3];
        String second = h[4];
        String name = Protocol.rest(h, 5);
        if (!receive(fileId, size, checksum, name, in, dir)) {
            Protocol.writeHeader(out, "ERROR checksum diferit");
            return;
        }
        try {
            replicate(fileId, size, checksum, name, second, dir);
        } catch (IOException e) {
            deleteLocal(fileId, dir); // un fisier are doua copii sau niciuna
            log("copia lui " + name + " pe " + second + " a esuat: " + e.getMessage());
            Protocol.writeHeader(out, "ERROR copia pe " + second + " a esuat");
            return;
        }

        boolean accepted;
        try {
            accepted = commit(fileId, second, checksum);
        } catch (IOException e) {
            // COMMIT poate fi inregistrat chiar daca raspunsul s-a pierdut, deci copiile nu se sterg
            log("COMMIT fara raspuns pentru " + name + ": " + e.getMessage());
            Protocol.writeHeader(out, "ERROR coordonatorul nu a confirmat fisierul");
            return;
        }
        if (!accepted) {
            deleteLocal(fileId, dir);
            Protocol.writeHeader(out, "ERROR coordonatorul a refuzat fisierul");
            deleteFrom(second, fileId, dir);
            return;
        }
        log("primit " + name + " (" + size + " octeti), copie pe " + second + ", ID " + fileId);
        Protocol.writeHeader(out, "STORED " + checksum);
    }

    // REPLICATE <id> <dimensiune> <sha256> <nume> + octeti  ->  STORED <sha256> sau ERROR <motiv>
    private static void handleReplicate(String[] h, DataInputStream in, DataOutputStream out, Path dir) throws IOException {
        UUID fileId = UUID.fromString(h[1]);
        String name = Protocol.rest(h, 4);
        if (!receive(fileId, Long.parseLong(h[2]), h[3], name, in, dir)) {
            Protocol.writeHeader(out, "ERROR checksum diferit");
            return;
        }
        log("primit copia lui " + name + ", ID " + fileId);
        Protocol.writeHeader(out, "STORED " + h[3]);
    }

    // salveaza fisierul si .meta; intoarce false daca octetii primiti nu au checksum-ul asteptat
    private static boolean receive(UUID fileId, long size, String checksum, String name, DataInputStream in, Path dir)
            throws IOException {
        Path tmp = dir.resolve(fileId + ".part");
        try {
            if (!Protocol.receiveBytes(in, size, tmp).equals(checksum)) return false;
            Files.move(tmp, dir.resolve(fileId.toString()), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp); // ramane doar daca transferul a esuat
        }
        writeMeta(dir.resolve(fileId + ".meta"), fileId, name, size, checksum);
        return true;
    }

    // trimite fisierul salvat local nodului care tine a doua copie
    private static void replicate(UUID fileId, long size, String checksum, String name, String second, Path dir)
            throws IOException {
        Discovery.Member m = discovery.members().get(second);
        if (m == null) throw new IOException("nod necunoscut");
        try (Socket s = Protocol.connect(m.address().getHostAddress(), m.port(), Protocol.TRANSFER_TIMEOUT_MS);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "REPLICATE " + fileId + " " + size + " " + checksum + " " + name);
            try (InputStream data = Files.newInputStream(dir.resolve(fileId.toString()))) {
                data.transferTo(out);
            }
            out.flush();
            String[] r = Protocol.readHeader(in);
            if (!r[0].equals("STORED")) throw new IOException(Protocol.rest(r, 0));
        }
    }

    // anunta coordonatorul ca ambele copii sunt salvate; intoarce false daca acesta refuza fisierul
    private static boolean commit(UUID fileId, String second, String checksum) throws IOException {
        if (election.isLeader()) return files.commit(fileId, List.of(id, second), checksum);
        String leader = election.leader();
        Discovery.Member m = leader == null ? null : discovery.members().get(leader);
        if (m == null) throw new IOException("niciun coordonator cunoscut");
        String[] h = Protocol.ask(m.address().getHostAddress(), m.port(),
                "COMMIT " + fileId + " " + id + " " + second + " " + checksum, Protocol.TIMEOUT_MS);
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
