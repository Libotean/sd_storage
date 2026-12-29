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
import java.util.function.Predicate;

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

    // STATUS  ->  NODE_LIST <cate> + cate un rand pentru fiecare nod, sau ERROR <motiv>
    private static void nodes() throws IOException, InterruptedException {
        Discovery.Member c = waitFor(Discovery.Member::coordinator, "coordonatorul");
        try (Socket s = new Socket(c.address(), c.port());
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            s.setSoTimeout(3000); // renunta daca coordonatorul nu raspunde in 3 s
            Protocol.writeHeader(out, "STATUS");
            String[] h = Protocol.readHeader(in);
            if (!h[0].equals("NODE_LIST")) {
                System.out.println(String.join(" ", h));
                return;
            }
            System.out.printf("%-6s %-22s %-8s %10s  %s%n", "nod", "adresa", "stare", "tacere ms", "rol");
            for (int i = 0; i < Integer.parseInt(h[1]); i++) {
                System.out.printf("%-6s %-22s %-8s %10s  %s%n", (Object[]) Protocol.readHeader(in));
            }
        }
    }

    // node este host:port sau ID-ul unui nod (ex. n2), caz in care adresa se afla din HELLO
    private static Socket connect(String node) throws IOException, InterruptedException {
        if (node.contains(":")) {
            String[] hp = node.split(":");
            return new Socket(hp[0], Integer.parseInt(hp[1]));
        }
        Discovery.Member m = waitFor(x -> x.id().equals(node), "nodul " + node);
        return new Socket(m.address(), m.port());
    }

    // asteapta cel mult 3 s un HELLO de la un nod care indeplineste conditia wanted
    private static Discovery.Member waitFor(Predicate<Discovery.Member> wanted, String what)
            throws IOException, InterruptedException {
        Discovery d = new Discovery(null, msg -> {});
        for (int waited = 0; waited < 3000; waited += 100) {
            for (Discovery.Member m : d.members().values()) {
                if (wanted.test(m)) return m;
            }
            Thread.sleep(100);
        }
        throw new IOException(what + " nu a fost auzit in 3 s");
    }

    // PUT <nume> <dimensiune> <sha256> + octeti  ->  STORED <sha256> sau ERROR <motiv>
    private static void put(String node, Path file) throws IOException, InterruptedException {
        String sha = Protocol.checksum(file); // checksum-ul se trimite in antet, inaintea continutului
        try (Socket s = connect(node);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "PUT " + file.getFileName() + " " + Files.size(file) + " " + sha);
            try (InputStream data = Files.newInputStream(file)) {
                data.transferTo(out); // copiaza pe bucati, nu incarca tot fisierul in memorie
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
            Path tmp = destDir.resolve(name + ".part"); // se redenumeste abia dupa verificarea checksum-ului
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
