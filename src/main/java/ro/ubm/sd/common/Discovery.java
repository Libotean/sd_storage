package ro.ubm.sd.common;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Descoperirea nodurilor prin UDP multicast. Un nod trimite grupului HELLO;<id>;<port TCP>
 * la fiecare secunda; oricine e in grup (nod sau client) tine o tabela cu nodurile auzite.
 */
public class Discovery {
    public static final String GROUP = "239.255.0.1"; // varianta solo: nu avem numar de echipa k
    public static final int PORT = 4446;
    public static final long INTERVAL_MS = 1000;

    public record Member(String id, InetAddress address, int port, long lastSeen) {
        @Override
        public String toString() {
            return id + "@" + address.getHostAddress() + ":" + port;
        }
    }

    private final String selfId;
    private final BiConsumer<Member, Integer> onNew; // (nodul nou, cate noduri cunoastem acum)
    private final Map<String, Member> members = new ConcurrentHashMap<>(); // scrie firul de ascultare, citesc altii
    private final InetSocketAddress group;
    private final MulticastSocket socket;

    // intra in grup si incepe sa asculte; selfId = null pentru client (nu are anunt propriu)
    public Discovery(String selfId, BiConsumer<Member, Integer> onNew) throws IOException {
        this.selfId = selfId;
        this.onNew = onNew;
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
        byte[] data = ("HELLO;" + selfId + ";" + tcpPort).getBytes(StandardCharsets.UTF_8);
        DatagramPacket packet = new DatagramPacket(data, data.length, group);
        daemon(() -> {
            while (true) {
                try {
                    socket.send(packet);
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

    private void listen() {
        byte[] buffer = new byte[1500];
        while (true) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                // doar primii getLength() octeti, altfel raman resturi din datagrama anterioara
                String[] p = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).split(";");
                if (p.length != 3 || !p[0].equals("HELLO") || p[1].equals(selfId)) continue; // ignoram anuntul propriu
                // adresa o luam din datagrama, nu din mesaj: nodul si-ar putea anunta o adresa gresita
                Member m = new Member(p[1], packet.getAddress(), Integer.parseInt(p[2]), System.currentTimeMillis());
                if (members.put(m.id(), m) == null) onNew.accept(m, members.size());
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
