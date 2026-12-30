package ro.ubm.sd.node;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Tabela de fisiere a coordonatorului, dupa nume. Se tine doar in memorie, deci se pierde la repornire.
 * Un nume este rezervat la ALLOCATE si devine fisier stocat la COMMIT.
 * Metodele sunt synchronized: doua incarcari simultane cu acelasi nume nu pot trece amandoua.
 */
class FileTable {
    // dupa acest timp, un nume rezervat de o incarcare esuata poate fi folosit din nou
    private static final long RESERVE_MS = 60_000;

    // checksum si nodes sunt null pana la COMMIT
    record Entry(UUID id, String name, long size, String checksum, List<String> nodes, long reservedAt) {
        boolean stored() {
            return nodes != null;
        }
    }

    private final Map<String, Entry> files = new HashMap<>();

    // intoarce ID-ul noului fisier sau null daca numele este ocupat
    synchronized UUID reserve(String name, long size) {
        long now = System.currentTimeMillis();
        Entry old = files.get(name);
        if (old != null && (old.stored() || now - old.reservedAt() < RESERVE_MS)) return null;
        UUID id = UUID.randomUUID();
        files.put(name, new Entry(id, name, size, null, null, now));
        return id;
    }

    // intoarce false daca rezervarea nu mai exista (a expirat si numele a fost luat, sau coordonatorul a repornit)
    synchronized boolean commit(UUID id, List<String> nodes, String checksum) {
        for (Entry e : files.values()) {
            if (e.id().equals(id)) {
                files.put(e.name(), new Entry(id, e.name(), e.size(), checksum, nodes, e.reservedAt()));
                return true;
            }
        }
        return false;
    }

    // elibereaza numele dupa o incarcare esuata; intoarce false daca fisierul este deja stocat sau necunoscut
    synchronized boolean abort(UUID id) {
        return files.values().removeIf(e -> e.id().equals(id) && !e.stored());
    }

    // intoarce null daca fisierul nu exista sau incarcarea lui nu s-a terminat
    synchronized Entry find(String name) {
        Entry e = files.get(name);
        return e != null && e.stored() ? e : null;
    }

    // fisierele stocate, in ordinea numelui
    synchronized List<Entry> list() {
        return files.values().stream().filter(Entry::stored).sorted(Comparator.comparing(Entry::name)).toList();
    }

    // sterge doar intrarea primita; un fisier nou incarcat intre timp cu acelasi nume ramane
    synchronized void remove(Entry e) {
        files.remove(e.name(), e);
    }

    synchronized long count(String node) {
        return files.values().stream().filter(e -> e.stored() && e.nodes().contains(node)).count();
    }
}
