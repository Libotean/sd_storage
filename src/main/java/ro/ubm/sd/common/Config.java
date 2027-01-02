package ro.ubm.sd.common;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Setarile din sd.properties, citite o singura data, din directorul in care este pornit procesul.
 * Daca fisierul sau o setare lipseste, procesul se opreste cu eroare.
 */
public class Config {
    private static final Path FILE = Path.of("sd.properties");
    private static final Properties VALUES = load();

    public static String text(String key) {
        String value = VALUES.getProperty(key, "").trim();
        if (value.isEmpty()) fail("lipseste setarea " + key);
        return value;
    }

    public static int number(String key) {
        String value = text(key);
        // cel mult 9 cifre, ca valoarea sa incapa in int
        if (!value.matches("[1-9][0-9]{0,8}")) fail(key + " trebuie sa fie un numar pozitiv, nu " + value);
        return Integer.parseInt(value);
    }

    public static void fail(String message) {
        System.err.println("Eroare in " + FILE.toAbsolutePath() + ": " + message);
        System.exit(1);
    }

    private static Properties load() {
        Properties p = new Properties();
        try (Reader in = Files.newBufferedReader(FILE)) {
            p.load(in);
        } catch (IOException | IllegalArgumentException e) {
            fail("fisierul nu poate fi citit (" + e + ")");
        }
        return p;
    }
}
