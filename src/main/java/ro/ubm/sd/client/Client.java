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

public class Client {
    private static final int PUT_ATTEMPTS = 3;

    public static void main(String[] args) {
        if (args.length == 0) usage("lipseste comanda");
        try {
            switch (args[0]) {
                case "put" -> {
                    if (args.length != 2) usage("put <fisier>");
                    put(Path.of(args[1]));
                }
                case "get" -> {
                    if (args.length != 3) usage("get <nume> <director destinatie>");
                    get(args[1], Path.of(args[2]));
                }
                case "ls" -> ls();
                case "rm" -> {
                    if (args.length != 2) usage("rm <nume>");
                    rm(args[1]);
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
        Discovery.Member c = findCoordinator();
        try (Socket s = Protocol.connect(c.address().getHostAddress(), c.port(), Protocol.TIMEOUT_MS);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "STATUS");
            String[] h = Protocol.readHeader(in);
            check(h, "NODE_LIST");
            System.out.printf("%-6s %-22s %-8s %10s %8s  %s%n", "nod", "adresa", "stare", "tacere ms", "fisiere", "rol");
            for (int i = 0; i < Integer.parseInt(h[1]); i++) {
                System.out.printf("%-6s %-22s %-8s %10s %8s  %s%n", (Object[]) Protocol.readHeader(in));
            }
        }
    }

    // trimite cererea coordonatorului; orice alt raspuns decat expected este o eroare
    private static String[] askCoordinator(String request, String expected, int timeoutMs)
            throws IOException, InterruptedException {
        Discovery.Member c = findCoordinator();
        String[] h = Protocol.ask(c.address().getHostAddress(), c.port(), request, timeoutMs);
        check(h, expected);
        return h;
    }

    private static void check(String[] h, String expected) throws IOException {
        if (!h[0].equals(expected)) throw new IOException(Protocol.rest(h, 0));
    }

    // asteapta cel mult 3 s un HELLO de la coordonator
    private static Discovery.Member findCoordinator() throws IOException, InterruptedException {
        Discovery d = new Discovery(null, msg -> {});
        for (int waited = 0; waited < 3000; waited += 100) {
            for (Discovery.Member m : d.members().values()) {
                if (m.coordinator()) return m;
            }
            Thread.sleep(100);
        }
        throw new IOException("coordonatorul nu a fost auzit in 3 s");
    }

    // coordonatorul alege doua noduri (ALLOCATE); daca incarcarea esueaza, cererea se reia cu alte noduri
    private static void put(Path file) throws IOException, InterruptedException {
        String name = file.getFileName().toString();
        long size = Files.size(file);
        String sha = Protocol.checksum(file); // checksum-ul se trimite in antet, inaintea continutului
        for (int attempt = 1; ; attempt++) {
            // NODES <id fisier> <nod> <adresa> <port> <nodul copiei>
            String[] a = askCoordinator("ALLOCATE " + size + " " + name, "NODES", Protocol.TIMEOUT_MS);
            try {
                upload(file, name, size, sha, a);
                System.out.println("stocat " + name + " pe " + a[2] + " si " + a[5] + ", ID " + a[1]);
                return;
            } catch (IOException e) {
                try {
                    askCoordinator("ABORT " + a[1], "OK", Protocol.TIMEOUT_MS); // elibereaza numele
                } catch (IOException notReleased) {
                    throw e;
                }
                if (attempt == PUT_ATTEMPTS) throw e;
                System.out.println("incarcare esuata pe " + a[2] + " si " + a[5] + " (" + e.getMessage() + "), se reia");
                Thread.sleep(Discovery.SUSPECT_MS); // un nod oprit devine SUSPECT si nu mai este ales
            }
        }
    }

    // trimite fisierul primului nod (PUT); acesta il copiaza pe al doilea inainte sa raspunda
    private static void upload(Path file, String name, long size, String sha, String[] a) throws IOException {
        // raspunsul vine dupa copierea pe al doilea nod: timp fix plus durata copierii la minimum 5 MB/s
        int timeoutMs = 2 * Protocol.TRANSFER_TIMEOUT_MS + (int) (size / 5000);
        try (Socket s = Protocol.connect(a[3], Integer.parseInt(a[4]), timeoutMs);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "PUT " + a[1] + " " + size + " " + sha + " " + a[5] + " " + name);
            try (InputStream data = Files.newInputStream(file)) {
                data.transferTo(out); // copiaza pe bucati, nu incarca tot fisierul in memorie
            }
            out.flush();
            check(Protocol.readHeader(in), "STORED");
        }
    }

    // coordonatorul spune unde sunt copiile (LOCATE); daca prima nu poate fi descarcata, se incearca a doua
    private static void get(String name, Path destDir) throws IOException, InterruptedException {
        // LOCATIONS <id fisier> + <nod> <adresa> <port> pentru fiecare copie
        String[] a = askCoordinator("LOCATE " + name, "LOCATIONS", Protocol.TIMEOUT_MS);
        Files.createDirectories(destDir);
        for (int i = 2; i < a.length; i += 3) {
            try {
                download(a[1], a[i + 1], Integer.parseInt(a[i + 2]), name, destDir);
                System.out.println("descarcat " + destDir.resolve(name) + " de pe " + a[i] + ", checksum OK");
                return;
            } catch (IOException e) {
                System.out.println("copia de pe " + a[i] + " nu poate fi descarcata: " + e.getMessage());
            }
        }
        throw new IOException("nicio copie accesibila pentru " + name);
    }

    // descarca fisierul direct de la nod (GET)
    private static void download(String fileId, String host, int port, String name, Path destDir) throws IOException {
        Path tmp = destDir.resolve(name + ".part"); // se redenumeste abia dupa verificarea checksum-ului
        try (Socket s = Protocol.connect(host, port, Protocol.TRANSFER_TIMEOUT_MS);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "GET " + fileId);
            String[] h = Protocol.readHeader(in);
            check(h, "FILE");
            String actual = Protocol.receiveBytes(in, Long.parseLong(h[1]), tmp);
            if (!actual.equals(h[2])) throw new IOException("checksum diferit");
            Files.move(tmp, destDir.resolve(name), StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp); // ramane doar daca descarcarea a esuat
        }
    }

    // LIST  ->  FILES <cate> + cate un rand <id fisier> <dimensiune> <noduri> <nume>
    private static void ls() throws IOException, InterruptedException {
        Discovery.Member c = findCoordinator();
        try (Socket s = Protocol.connect(c.address().getHostAddress(), c.port(), Protocol.TIMEOUT_MS);
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            Protocol.writeHeader(out, "LIST");
            String[] h = Protocol.readHeader(in);
            check(h, "FILES");
            int count = Integer.parseInt(h[1]);
            if (count == 0) {
                System.out.println("niciun fisier stocat");
                return;
            }
            System.out.printf("%-30s %12s  %-10s %s%n", "nume", "dimensiune", "noduri", "ID");
            for (int i = 0; i < count; i++) {
                String[] f = Protocol.readHeader(in);
                System.out.printf("%-30s %12s  %-10s %s%n", Protocol.rest(f, 3), f[1], f[2], f[0]);
            }
        }
    }

    // REMOVE <nume>  ->  REMOVED + <nod> <STERS sau CAZUT> pentru fiecare copie
    private static void rm(String name) throws IOException, InterruptedException {
        String[] h = askCoordinator("REMOVE " + name, "REMOVED",
                Protocol.TRANSFER_TIMEOUT_MS); // coordonatorul asteapta la randul lui raspunsul nodului
        System.out.println("sters " + name + " din lista");
        for (int i = 1; i < h.length; i += 2) {
            System.out.println("  " + h[i] + ": " + (h[i + 1].equals("CAZUT")
                    ? "nod CAZUT, copia ramane pe discul lui" : "copie stearsa"));
        }
    }

    private static void usage(String eroare) {
        System.err.println("Eroare: " + eroare);
        System.err.println("Utilizare: Client put fisier");
        System.err.println("           Client get nume director_destinatie");
        System.err.println("           Client ls");
        System.err.println("           Client rm nume");
        System.err.println("           Client nodes");
        System.exit(1);
    }
}
