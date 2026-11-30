package ro.ubm.sd.client;

import ro.ubm.sd.common.Discovery;
import ro.ubm.sd.common.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;

public class Client {
    public static void main(String[] args) {
        if (args.length == 0) usage("lipseste comanda");
        try {
            switch (args[0]) {
                case "put" -> {
                    if (args.length != 3) usage("put <nod> <fisier>");
                    put(args[1], Path.of(args[2]));
                }
                case "get" -> {
                    if (args.length != 4) usage("get <nod> <nume> <director destinatie>");
                    get(args[1], args[2], Path.of(args[3]));
                }
                case "nodes" -> nodes();
                default -> usage("comanda necunoscuta: " + args[0]);
            }
        } catch (IOException | InterruptedException | RuntimeException e) {
            System.err.println("Eroare: " + e);
            System.exit(1);
        }
    }

    // asculta grupul 3 s (mai mult decat intervalul HELLO) si afiseaza nodurile auzite; clientul nu se anunta
    private static void nodes() throws IOException, InterruptedException {
        Discovery d = new Discovery(null, (m, n) -> {});
        Thread.sleep(3000);
        if (d.members().isEmpty()) System.out.println("niciun nod auzit in 3 s");
        d.members().values().stream()
                .sorted(Comparator.comparing(Discovery.Member::id))
                .forEach(System.out::println);
    }

    // nodul e dat ca host:port (direct) sau ca ID, de exemplu n2 (aflat din anunturile HELLO)
    private static Socket connect(String node) throws IOException, InterruptedException {
        if (node.contains(":")) {
            String[] hp = node.split(":");
            return new Socket(hp[0], Integer.parseInt(hp[1]));
        }
        Discovery d = new Discovery(null, (m, n) -> {});
        for (int waited = 0; waited < 3000; waited += 100) { // ne oprim cum il auzim, de obicei sub 1 s
            Discovery.Member m = d.members().get(node);
            if (m != null) return new Socket(m.address(), m.port());
            Thread.sleep(100);
        }
        throw new IOException("nodul " + node + " nu a fost auzit in 3 s");
    }

    // PUT <nume> <dimensiune> <sha256> + octeti  ->  STORED <sha256> sau ERROR <motiv>
    private static void put(String node, Path file) throws IOException, InterruptedException {
        String sha = Protocol.checksum(file); // amprenta merge in antet, deci o calculam inainte
        try (Socket s = connect(node);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "PUT " + file.getFileName() + " " + Files.size(file) + " " + sha);
            try (InputStream data = Files.newInputStream(file)) {
                data.transferTo(out); // pe bucati, oricat de mare ar fi fisierul
            }
            out.flush();
            System.out.println(String.join(" ", Protocol.readHeader(in)));
        }
    }

    // GET <nume>  ->  FILE <dimensiune> <sha256> + octeti, sau NOT_FOUND
    private static void get(String node, String name, Path destDir) throws IOException, InterruptedException {
        try (Socket s = connect(node);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "GET " + name);
            String[] h = Protocol.readHeader(in);
            if (!h[0].equals("FILE")) {
                System.out.println(String.join(" ", h));
                return;
            }
            Files.createDirectories(destDir);
            Path tmp = destDir.resolve(name + ".part"); // ca la nod: fisierul apare doar daca e complet
            String actual = Protocol.receiveBytes(in, Long.parseLong(h[1]), tmp);
            if (!actual.equals(h[2])) {
                Files.delete(tmp);
                System.out.println("checksum diferit, fisierul a fost sters");
                return;
            }
            Files.move(tmp, destDir.resolve(name), StandardCopyOption.REPLACE_EXISTING);
            System.out.println("descarcat " + destDir.resolve(name) + ", checksum OK");
        }
    }

    private static void usage(String eroare) {
        System.err.println("Eroare: " + eroare);
        System.err.println("Utilizare: Client put n1 fisier");
        System.err.println("           Client get n1 nume director_destinatie");
        System.err.println("           Client nodes");
        System.err.println("Nodul se da prin ID (n1) sau direct ca adresa:port (localhost:7001).");
        System.exit(1);
    }
}
