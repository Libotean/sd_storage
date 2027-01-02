package ro.ubm.sd.node;

import ro.ubm.sd.common.Config;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Tabela de fisiere a coordonatorului, dupa nume. Se tine doar in memorie; un coordonator nou o reface
 * din fisierele .meta raportate de noduri (addCopy).
 * Un nume este rezervat la ALLOCATE si devine fisier stocat la COMMIT.
 * Metodele sunt synchronized: doua incarcari simultane cu acelasi nume nu pot trece amandoua.
 */
class FileTable {
    // dupa acest timp, un nume rezervat de o incarcare esuata poate fi folosit din nou
    private static final long RESERVE_MS = Config.number("rezervare.ms");

    // checksum si nodes sunt null pana la COMMIT
    record Entry(UUID id, String name, long size, String checksum, List<String> nodes, long reservedAt) {
        boolean stored() {
            return nodes != null;
        }
    }

    private final Map<String, Entry> files = new HashMap<>();
    // fisiere raportate de noduri al caror nume este folosit de alt fisier din tabela
    private final Map<UUID, Entry> duplicates = new HashMap<>();
    // fisiere sterse sau abandonate; o copie ramasa pe un nod nu le readuce in tabela
    private final Set<UUID> removed = new HashSet<>();

    // removed se pastreaza: un fisier sters ramane sters
    synchronized void clear() {
        files.clear();
        duplicates.clear();
    }

    // adauga o copie raportata de un nod; doua fisiere cu acelasi nume pot aparea dupa o incarcare esuata,
    // iar in tabela ramane cel cu mai multe copii; intoarce false daca fisierul a fost sters, deci copia este in plus
    synchronized boolean addCopy(String node, UUID id, String name, long size, String checksum) {
        if (removed.contains(id)) return false;
        Entry current = files.get(name);
        boolean same = current != null && current.id().equals(id);
        if (same && !current.stored()) return true; // incarcare in curs, se inregistreaza la COMMIT
        Entry known = same ? current : duplicates.get(id);
        List<String> nodes = new ArrayList<>(known == null ? List.of() : known.nodes());
        if (!nodes.contains(node)) nodes.add(node);
        Entry updated = new Entry(id, name, size, checksum, nodes, 0);
        if (current == null || same) {
            files.put(name, updated);
        } else if (current.stored() && nodes.size() > current.nodes().size()) {
            files.put(name, updated);
            duplicates.remove(id);
            duplicates.put(current.id(), current);
        } else {
            duplicates.put(id, updated);
        }
        return true;
    }

    synchronized boolean isRemoved(UUID id) {
        return removed.contains(id);
    }

    synchronized List<UUID> removedIds() {
        return List.copyOf(removed);
    }

    // scoate fisierul din tabela definitiv si intoarce nodurile despre care se stie ca au o copie
    synchronized Set<String> markRemoved(UUID id) {
        removed.add(id);
        Set<String> nodes = new HashSet<>();
        for (Map<?, Entry> map : List.of(files, duplicates)) {
            map.values().removeIf(e -> {
                if (!e.id().equals(id)) return false;
                if (e.stored()) nodes.addAll(e.nodes());
                return true;
            });
        }
        return nodes;
    }

    // celelalte fisiere raportate cu acelasi nume
    synchronized List<UUID> duplicatesOf(String name) {
        return duplicates.values().stream().filter(e -> e.name().equals(name)).map(Entry::id).toList();
    }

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

    synchronized long count(String node) {
        return files.values().stream().filter(e -> e.stored() && e.nodes().contains(node)).count();
    }
}
