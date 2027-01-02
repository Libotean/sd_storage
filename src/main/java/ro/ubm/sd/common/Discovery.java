package ro.ubm.sd.common;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Descoperirea nodurilor prin UDP multicast. Un nod trimite grupului HELLO;<id>;<port TCP>;<nr>;<rol>
 * la fiecare INTERVAL_MS; oricine e in grup (nod sau client) tine o tabela cu nodurile auzite.
 * HELLO este si heartbeat: un nod care tace prea mult devine SUSPECT, apoi CAZUT.
 * nr creste cu fiecare mesaj si reincepe de la 1 cand procesul este repornit.
 * rol este COORDONATOR sau NOD; asa afla clientul cine este coordonatorul.
 */
public class Discovery {
    public static final String GROUP = Config.text("multicast.group"); // adresa grupului multicast, aceeasi pentru toate nodurile
    public static final int PORT = Config.number("multicast.port");
    public static final long INTERVAL_MS = Config.number("hello.ms");
    public static final long SUSPECT_MS = Config.number("suspect.ms");
    public static final long FAIL_MS = Config.number("cazut.ms"); // un nod cazut trebuie detectat in cel mult 5 s (cerinte.md)
    private static final long CHECK_MS = Config.number("verificare.ms");

    public enum State { ACTIV, SUSPECT, CAZUT }

    public record Member(String id, InetAddress address, int port, long nr, boolean coordinator, long lastSeen, State state) {
        @Override
        public String toString() {
            return id + "@" + address.getHostAddress() + ":" + port;
        }
    }

    private final String selfId;
    private final Consumer<String> log; // apelat la fiecare schimbare de stare a unui nod
    // celelalte noduri, dupa ID; modificarile se fac in synchronized (members)
    private final Map<String, Member> members = new ConcurrentHashMap<>();
    private final InetSocketAddress group;
    private final MulticastSocket socket;
    private volatile Consumer<String> coordinatorHeard = id -> {}; // apelat la fiecare HELLO al unui coordonator
    private Consumer<String> nodeFailed; // apelat cand un nod devine CAZUT
    private volatile boolean selfHeard = false; // s-a primit un HELLO cu ID-ul selfId

    // intra in grup si porneste ascultarea; selfId este null la client, care nu trimite HELLO
    public Discovery(String selfId, Consumer<String> log) throws IOException {
        this.selfId = selfId;
        this.log = log;
        group = new InetSocketAddress(InetAddress.getByName(GROUP), PORT);
        socket = new MulticastSocket(PORT);
        socket.joinGroup(group, null);
        daemon(this::listen, "descoperire-ascultare");
    }

    public Map<String, Member> members() {
        return members;
    }

    // ID-ul este litera n urmata de un numar, folosit la alegerea coordonatorului
    public static boolean validId(String id) {
        return id.matches("n[0-9]{1,9}");
    }

    public static int idNumber(String id) {
        if (!validId(id)) throw new IllegalArgumentException("ID invalid: " + id);
        return Integer.parseInt(id.substring(1));
    }

    // asculta doua intervale HELLO daca alt nod foloseste deja ID-ul; se apeleaza inainte de announce(), cand nodul nu trimite inca HELLO
    public boolean idInUse() throws InterruptedException {
        Thread.sleep(2 * INTERVAL_MS);
        return selfHeard;
    }

    // trimite HELLO la fiecare INTERVAL_MS; rolul se citeste de fiecare data, pentru ca se poate schimba
    public void announce(int tcpPort, BooleanSupplier coordinator) {
        daemon(() -> {
            for (long nr = 1; ; nr++) {
                String role = coordinator.getAsBoolean() ? "COORDONATOR" : "NOD";
                byte[] data = ("HELLO;" + selfId + ";" + tcpPort + ";" + nr + ";" + role).getBytes(StandardCharsets.UTF_8);
                try {
                    socket.send(new DatagramPacket(data, data.length, group));
                } catch (IOException e) {
                    log.accept("anunt HELLO esuat: " + e.getMessage());
                }
                try {
                    Thread.sleep(INTERVAL_MS);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "descoperire-anunt");
    }

    // porneste verificarea heartbeat-urilor; folosita doar de noduri
    public void watch(Consumer<String> coordinatorHeard, Consumer<String> nodeFailed) {
        this.coordinatorHeard = coordinatorHeard;
        this.nodeFailed = nodeFailed;
        daemon(() -> {
            while (true) {
                check();
                try {
                    Thread.sleep(CHECK_MS);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "heartbeat-verificare");
    }

    // actualizeaza starea nodurilor dupa timpul trecut de la ultimul HELLO; nodurile cazute raman in tabela
    private void check() {
        synchronized (members) { // firul care primeste HELLO modifica aceeasi tabela
            long now = System.currentTimeMillis();
            for (Member m : members.values()) {
                long silence = now - m.lastSeen();
                State state = silence > FAIL_MS ? State.CAZUT : silence > SUSPECT_MS ? State.SUSPECT : State.ACTIV;
                if (state == m.state()) continue;
                members.put(m.id(), new Member(m.id(), m.address(), m.port(), m.nr(), m.coordinator(), m.lastSeen(), state));
                log.accept(m.id() + " " + state + ": niciun heartbeat de " + silence + " ms (ultimul #" + m.nr() + ")");
                if (state == State.CAZUT) nodeFailed.accept(m.id());
            }
        }
    }

    private void onHello(String id, InetAddress address, int port, long nr, boolean coordinator) {
        synchronized (members) {
            Member m = new Member(id, address, port, nr, coordinator, System.currentTimeMillis(), State.ACTIV);
            Member old = members.put(id, m);
            if (old == null) {
                log.accept("nod descoperit: " + m + " (cunosc acum " + members.size() + ")");
                return;
            }
            long silence = m.lastSeen() - old.lastSeen();
            if (nr <= old.nr()) { // un nod repornit repede poate fi inca ACTIV in tabela
                log.accept(id + " REPORNIT: numerele au reinceput de la #" + nr + " (ultimul era #" + old.nr()
                        + "), dupa " + silence + " ms de tacere");
            } else if (old.state() != State.ACTIV) {
                log.accept(id + " A REVENIT din " + old.state() + " dupa " + silence + " ms, fara repornire"
                        + (old.state() == State.CAZUT ? " -> declaratia CAZUT a fost gresita" : ""));
            }
        }
    }

    private void listen() {
        byte[] buffer = new byte[1500];
        while (true) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                // bufferul e refolosit, deci sunt valizi doar primii getLength() octeti
                String[] p = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).split(";");
                if (p.length != 5 || !p[0].equals("HELLO") || !validId(p[1])) continue; // mesaj invalid
                if (p[1].equals(selfId)) {
                    selfHeard = true;
                    continue;
                }
                // adresa nodului este adresa sursa a datagramei
                onHello(p[1], packet.getAddress(), Integer.parseInt(p[2]), Long.parseLong(p[3]), p[4].equals("COORDONATOR"));
                if (p[4].equals("COORDONATOR")) coordinatorHeard.accept(p[1]);
            } catch (NumberFormatException e) {
                // port sau nr invalid: mesajul este ignorat
            } catch (IOException e) {
                String msg = "ascultarea grupului s-a oprit: " + e.getMessage();
                if (selfId == null) System.err.println(msg); // clientul nu are jurnal
                else log.accept(msg);
                return;
            }
        }
    }

    // firele daemon nu impiedica oprirea clientului la sfarsitul lui main
    private static void daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        t.start();
    }
}
