package ro.ubm.sd.common;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Descoperirea nodurilor prin UDP multicast. Un nod trimite grupului HELLO;<id>;<port TCP>;<nr>
 * la fiecare secunda; oricine e in grup (nod sau client) tine o tabela cu nodurile auzite.
 * HELLO este si heartbeat: un nod care tace prea mult devine SUSPECT, apoi CAZUT.
 * nr creste cu fiecare mesaj si reincepe de la 1 cand procesul este repornit.
 */
public class Discovery {
    public static final String GROUP = "239.255.0.1"; // varianta solo: nu avem numar de echipa k
    public static final int PORT = 4446;
    public static final long INTERVAL_MS = 1000;
    public static final long SUSPECT_MS = 2000;
    public static final long FAIL_MS = 4000; // sub tinta de 5 s din cerinte.md
    private static final long CHECK_MS = 100;

    public enum State { ACTIV, SUSPECT, CAZUT }

    public record Member(String id, InetAddress address, int port, long nr, long lastSeen, State state) {
        @Override
        public String toString() {
            return id + "@" + address.getHostAddress() + ":" + port;
        }
    }

    private final String selfId;
    private final Consumer<String> log; // primeste fiecare schimbare: nod nou, suspect, cazut, revenit
    private final Map<String, Member> members = new ConcurrentHashMap<>(); // se scrie doar sub synchronized (members)
    private final InetSocketAddress group;
    private final MulticastSocket socket;

    // intra in grup si incepe sa asculte; selfId = null pentru client (nu are anunt propriu)
    public Discovery(String selfId, Consumer<String> log) throws IOException {
        this.selfId = selfId;
        this.log = log;
        group = new InetSocketAddress(InetAddress.getByName(GROUP), PORT);
        socket = new MulticastSocket(PORT);
        socket.joinGroup(group, null); // fara joinGroup nu primim nimic
        daemon(this::listen, "descoperire-ascultare");
    }

    public Map<String, Member> members() {
        return members;
    }

    // trimite HELLO la fiecare INTERVAL_MS; un anunt pierdut nu conteaza, vine altul
    public void announce(int tcpPort) {
        daemon(() -> {
            for (long nr = 1; ; nr++) {
                byte[] data = ("HELLO;" + selfId + ";" + tcpPort + ";" + nr).getBytes(StandardCharsets.UTF_8);
                try {
                    socket.send(new DatagramPacket(data, data.length, group));
                } catch (IOException e) {
                    System.err.println("anunt HELLO esuat: " + e.getMessage());
                }
                try {
                    Thread.sleep(INTERVAL_MS);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "descoperire-anunt");
    }

    // verifica periodic cine a tacut prea mult; il porneste doar nodul, clientul asculta prea putin
    public void watch() {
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

    // nodul cazut ramane in tabela, ca sa-i recunoastem revenirea
    private void check() {
        synchronized (members) { // altfel am putea suprascrie un HELLO sosit chiar acum
            long now = System.currentTimeMillis();
            for (Member m : members.values()) {
                long silence = now - m.lastSeen();
                State state = silence > FAIL_MS ? State.CAZUT : silence > SUSPECT_MS ? State.SUSPECT : State.ACTIV;
                if (state == m.state()) continue;
                members.put(m.id(), new Member(m.id(), m.address(), m.port(), m.nr(), m.lastSeen(), state));
                log.accept(m.id() + " " + state + ": niciun heartbeat de " + silence + " ms (ultimul #" + m.nr() + ")");
            }
        }
    }

    private void onHello(String id, InetAddress address, int port, long nr) {
        synchronized (members) {
            Member m = new Member(id, address, port, nr, System.currentTimeMillis(), State.ACTIV);
            Member old = members.put(id, m);
            if (old == null) {
                log.accept("nod descoperit: " + m + " (cunosc acum " + members.size() + ")");
                return;
            }
            long silence = m.lastSeen() - old.lastSeen();
            if (nr <= old.nr()) { // si cand era inca ACTIV: repornirea poate dura sub 2 s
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
                // doar primii getLength() octeti, altfel raman resturi din datagrama anterioara
                String[] p = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).split(";");
                if (p.length != 4 || !p[0].equals("HELLO") || p[1].equals(selfId)) continue; // ignoram anuntul propriu
                // adresa o luam din datagrama, nu din mesaj: nodul si-ar putea anunta o adresa gresita
                onHello(p[1], packet.getAddress(), Integer.parseInt(p[2]), Long.parseLong(p[3]));
            } catch (NumberFormatException e) {
                // datagrama straina sau stricata: o ignoram, firul trebuie sa asculte mai departe
            } catch (IOException e) {
                System.err.println("ascultarea grupului s-a oprit: " + e.getMessage());
                return;
            }
        }
    }

    // fir daemon: nu tine procesul pornit dupa ce main se termina (important la client)
    private static void daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        t.start();
    }
}
