package ro.ubm.sd.node;

import ro.ubm.sd.common.Config;
import ro.ubm.sd.common.Discovery;
import ro.ubm.sd.common.Protocol;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Alegerea coordonatorului cu algoritmul Bully (Laboratorul 5): castiga nodul pornit cu cel mai mare ID.
 * ELECTION se trimite nodurilor cu ID mai mare, iar raspunsul lor este OK.
 * COORDINATOR se trimite de castigator nodurilor cu ID mai mic, iar raspunsul lor este ACK.
 */
class Election {
    private static final int ANSWER_MS = Config.number("alegere.raspuns.ms"); // un nod care nu raspunde in acest timp este considerat cazut
    private static final int WAIT_MS = Config.number("alegere.coordonator.ms");  // asteptarea mesajului COORDINATOR dupa ce s-a primit OK

    private final String selfId;
    private final Discovery discovery;
    private final Consumer<String> log;
    private final Runnable roleTaken; // apelat inainte ca acest nod sa preia rolul de coordonator
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final AtomicBoolean electing = new AtomicBoolean(false); // alegere in desfasurare la acest nod
    private final Object lock = new Object(); // pentru asteptarea mesajului COORDINATOR
    private volatile String leader; // null = necunoscut

    Election(String selfId, Discovery discovery, Consumer<String> log, Runnable roleTaken) {
        this.selfId = selfId;
        this.discovery = discovery;
        this.log = log;
        this.roleTaken = roleTaken;
    }

    String leader() {
        return leader;
    }

    boolean isLeader() {
        return selfId.equals(leader);
    }

    // ruleaza pe alt fir, ca raspunsul OK sa nu astepte sfarsitul alegerii
    void startElection(String reason) {
        if (!electing.compareAndSet(false, true)) return; // un nod nu ruleaza doua alegeri deodata
        log.accept("ALEGERE pornita (" + reason + ")");
        pool.submit(this::runElection);
    }

    private void runElection() {
        try {
            while (true) {
                boolean anyOk = false;
                for (Discovery.Member m : discovery.members().values()) {
                    if (compare(m.id(), selfId) > 0 && send(m, "ELECTION").equals("OK")) anyOk = true;
                }
                if (!electing.get()) return; // COORDINATOR a sosit intre timp
                if (!anyOk) {
                    becomeCoordinator();
                    return;
                }
                // un nod mai mare a preluat alegerea
                long deadline = System.currentTimeMillis() + WAIT_MS;
                synchronized (lock) {
                    long left;
                    while (electing.get() && (left = deadline - System.currentTimeMillis()) > 0) lock.wait(left);
                }
                if (!electing.get()) return;
                log.accept("niciun COORDINATOR in " + WAIT_MS + " ms, reiau alegerea");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void becomeCoordinator() {
        // o alegere castigata de coordonatorul in functie nu schimba rolul, deci tabela lui ramane valabila
        if (!isLeader()) roleTaken.run();
        setLeader(selfId);
        log.accept("*** SUNT COORDONATOR ***");
        for (Discovery.Member m : discovery.members().values()) {
            if (compare(m.id(), selfId) < 0) send(m, "COORDINATOR");
        }
    }

    // ELECTION de la un nod mai mic; raspunsul OK este trimis de StorageNode
    void onElection(String from) {
        log.accept("<- ELECTION de la " + from);
        startElection("ELECTION de la " + from);
    }

    void onCoordinator(String from) {
        boolean smaller = compare(from, selfId) < 0; // inainte de setLeader, ca un ID invalid sa fie respins
        setLeader(from);
        log.accept("coordonator nou: " + from);
        // un nod mai mic nu are dreptul sa fie coordonator cat timp acest nod este pornit
        if (smaller) startElection(from + " are ID mai mic");
    }

    // caderea unui nod care nu este coordonator nu cere o alegere
    void onNodeFailed(String id) {
        if (!id.equals(leader)) return;
        leader = null;
        startElection("coordonatorul " + id + " a cazut");
    }

    // HELLO cu rolul COORDONATOR: corecteaza cazul in care mesajul COORDINATOR nu a ajuns,
    // de exemplu cand doua noduri pornesc simultan si nu se cunosc inca
    void onCoordinatorHello(String from) {
        String current = leader;
        if (current == null || compare(from, current) > 0) {
            onCoordinator(from);
        } else if (isLeader()) {
            leader = null; // celalalt a putut modifica fisierele, deci rolul se preia din nou
            startElection(from + " se declara si el coordonator");
        }
    }

    private void setLeader(String id) {
        synchronized (lock) {
            leader = id;
            electing.set(false);
            lock.notifyAll(); // opreste asteptarea din runElection
        }
    }

    // intoarce tipul raspunsului sau "" daca nodul nu raspunde
    private String send(Discovery.Member m, String type) {
        log.accept("-> " + type + " " + m.id());
        try {
            return Protocol.ask(m.address().getHostAddress(), m.port(), type + " " + selfId, ANSWER_MS)[0];
        } catch (IOException e) {
            log.accept(m.id() + " nu raspunde (" + e.getClass().getSimpleName() + ")");
            return "";
        }
    }

    // comparare dupa numar, nu ca text: n10 este mai mare decat n9
    private static int compare(String a, String b) {
        return Integer.compare(Discovery.idNumber(a), Discovery.idNumber(b));
    }
}
