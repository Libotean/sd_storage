package ro.ubm.sd.node;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileTableTest {
    private final FileTable table = new FileTable(); // JUnit creeaza o tabela noua pentru fiecare test

    @Test
    void numeleOcupatEsteRefuzat() {
        assertNotNull(table.reserve("a.txt", 10));
        assertNull(table.reserve("a.txt", 10));
    }

    @Test
    void fisierulApareAbiaDupaCommit() {
        UUID id = table.reserve("a.txt", 10);
        assertNull(table.find("a.txt"));

        assertTrue(table.commit(id, List.of("n1", "n2"), "sha"));

        assertEquals(List.of("n1", "n2"), table.find("a.txt").nodes());
        assertEquals(1, table.list().size());
    }

    @Test
    void abortElibereazaNumele() {
        UUID id = table.reserve("a.txt", 10);

        assertTrue(table.abort(id));

        assertNotNull(table.reserve("a.txt", 10));
    }

    @Test
    void douaCopiiRaportateFormeazaUnSingurFisier() {
        UUID id = UUID.randomUUID();
        table.addCopy("n1", id, "a.txt", 10, "sha");
        table.addCopy("n2", id, "a.txt", 10, "sha");

        assertEquals(1, table.list().size());
        assertEquals(List.of("n1", "n2"), table.find("a.txt").nodes());
    }

    @Test
    void copiaUnuiFisierStersNuReapare() {
        UUID id = table.reserve("a.txt", 10);
        table.commit(id, List.of("n1", "n2"), "sha");
        table.markRemoved(id);

        assertFalse(table.addCopy("n2", id, "a.txt", 10, "sha"));
        assertNull(table.find("a.txt"));
    }
}
