import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Masoara debitul de incarcare: porneste cate un client pentru fiecare fisier, toti in paralel.
 * Nodurile trebuie pornite inainte, pe acelasi calculator sau pe calculatoare diferite din retea.
 * Fisierele de test se sterg la sfarsit, si local, si de pe noduri.
 *
 * Utilizare: java -cp target/classes TestDebit.java [numar fisiere] [MB pe fisier]
 */
public class TestDebit {
    public static void main(String[] args) throws Exception {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 10;
        int mb = args.length > 1 ? Integer.parseInt(args[1]) : 100;

        Path dir = Files.createTempDirectory("debit");
        List<Path> files = new ArrayList<>();
        int failed = 0;
        try {
            byte[] data = new byte[mb * 1024 * 1024];
            new Random().nextBytes(data);
            for (int i = 0; i < count; i++) {
                Path file = dir.resolve(dir.getFileName() + "-" + i + ".bin");
                files.add(file);
                Files.write(file, data);
            }

            long start = System.nanoTime();
            List<Process> clients = new ArrayList<>();
            for (Path file : files) clients.add(client("put", file.toString()));
            for (Process p : clients) {
                if (p.waitFor() != 0) failed++;
            }
            double seconds = (System.nanoTime() - start) / 1e9;

            // timpul include pornirea clientilor si calculul checksum-urilor
            System.out.printf("%nREZULTAT: %d x %d MB in %.1f s, %.0f MB/s, esuate: %d%n%n",
                    count, mb, seconds, (count - failed) * mb / seconds, failed);
        } finally {
            for (Path file : files) {
                client("rm", file.getFileName().toString()).waitFor();
                Files.deleteIfExists(file);
            }
            Files.delete(dir);
        }
        if (failed > 0) System.exit(1);
    }

    private static Process client(String command, String argument) throws IOException {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        return new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                "ro.ubm.sd.client.Client", command, argument).inheritIO().start();
    }
}
