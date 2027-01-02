package ro.ubm.sd.client;

import ro.ubm.sd.common.Config;
import ro.ubm.sd.common.Discovery;
import ro.ubm.sd.common.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.Console;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.regex.Pattern;

public class Client {
    private static final int PUT_ATTEMPTS = 3;

    private static final int COORDINATOR_WAIT_MS = Config.number("client.coordonator.ms");
    private static final Pattern WORD = Pattern.compile("(?:\"[^\"]*\"|[^\\s\"])+");
    private static final String HELP = """
            Comenzi:
              put fisier
              get nume director_destinatie
              ls
              rm nume
              nodes
              exit
            Un nume cu spatii se scrie intre ghilimele: put "raport final.pdf\"""";

    private static Discovery discovery; // asculta grupul cat timp clientul este pornit

    // cu argumente executa o singura comanda; fara argumente citeste comenzi pana la exit
    public static void main(String[] args) throws IOException {
        discovery = new Discovery(null, msg -> {});
        if (args.length > 0) {
            if (!execute(args)) System.exit(1);
            return;
        }
        System.out.println(HELP);
        // pe Windows, consola poate avea alt set de caractere decat cel implicit din Java
        Console console = System.console();
        BufferedReader input = new BufferedReader(new InputStreamReader(System.in,
                console != null ? console.charset() : Charset.defaultCharset()));
        while (true) {
            System.out.print("sd> ");
            System.out.flush();
            String line = input.readLine();
            if (line == null) return; // sfarsitul intrarii
            String[] words = split(line);
            if (words.length == 0) continue;
            if (words[0].equals("exit")) return;
            execute(words);
        }
    }

    // imparte linia dupa spatii; textul dintre ghilimele ramane un singur cuvant
    private static String[] split(String line) {
        return WORD.matcher(line).results().map(r -> r.group().replace("\"", "")).toArray(String[]::new);
    }

    // o eroare este afisata, fara sa opreasca programul; intoarce false daca a esuat comanda
    private static boolean execute(String[] args) {
        try {
            switch (args[0]) {
                case "put" -> {
                    if (args.length != 2) throw new IOException("utilizare: put fisier");
                    put(Path.of(args[1]));
                }
                case "get" -> {
                    if (args.length != 3) throw new IOException("utilizare: get nume director_destinatie");
                    get(args[1], Path.of(args[2]));
                }
                case "ls" -> ls();
                case "rm" -> {
                    if (args.length != 2) throw new IOException("utilizare: rm nume");
                    rm(args[1]);
                }
                case "nodes" -> nodes();
                default -> throw new IOException("comanda necunoscuta: " + args[0] + "\n" + HELP);
            }
            return true;
        } catch (IOException | InterruptedException | RuntimeException e) {
            System.err.println("Eroare: " + describe(e));
            return false;
        }
    }

    // textul afisat utilizatorului; erorile create in client au deja un mesaj clar
    private static String describe(Exception e) {
        if (e instanceof SocketException || e instanceof SocketTimeoutException || e instanceof EOFException) {
            return "nodul contactat nu raspunde, incearca din nou (" + e.getMessage() + ")";
        }
        return e.getClass() == IOException.class ? e.getMessage() : e.toString();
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
        if (h[0].equals(expected)) return;
        if (h[0].equals("NOT_FOUND")) throw new IOException("fisierul nu exista");
        throw new IOException(Protocol.rest(h, h[0].equals("ERROR") ? 1 : 0));
    }

    // asteapta cel mult COORDINATOR_WAIT_MS un HELLO de la coordonator
    private static Discovery.Member findCoordinator() throws IOException, InterruptedException {
        for (int waited = 0; waited < COORDINATOR_WAIT_MS; waited += 100) {
            long now = System.currentTimeMillis();
            for (Discovery.Member m : discovery.members().values()) {
                // un coordonator oprit ramane in lista, dar nu mai trimite HELLO
                if (m.coordinator() && now - m.lastSeen() < Discovery.SUSPECT_MS) return m;
            }
            Thread.sleep(100);
        }
        throw new IOException("niciun coordonator auzit in " + COORDINATOR_WAIT_MS / 1000 + " s; sunt nodurile pornite?");
    }

    // coordonatorul alege doua noduri (ALLOCATE); daca incarcarea esueaza, cererea se reia cu alte noduri
    private static void put(Path file) throws IOException, InterruptedException {
        if (!Files.isRegularFile(file)) throw new IOException("fisierul local nu exista: " + file);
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
                System.out.println("incarcare esuata pe " + a[2] + " si " + a[5] + " (" + describe(e) + "), se reia");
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
        if (Files.isRegularFile(destDir)) throw new IOException("destinatia nu este un director: " + destDir);
        Files.createDirectories(destDir);
        for (int i = 2; i < a.length; i += 3) {
            try {
                download(a[1], a[i + 1], Integer.parseInt(a[i + 2]), name, destDir);
                System.out.println("descarcat " + destDir.resolve(name) + " de pe " + a[i] + ", checksum OK");
                return;
            } catch (IOException e) {
                System.out.println("copia de pe " + a[i] + " nu poate fi descarcata: " + describe(e));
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

}
