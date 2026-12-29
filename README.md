# sd-storage - Sistem distribuit de stocare a fisierelor

Proiect la disciplina Sisteme Distribuite. Fisierele sunt stocate pe mai multe noduri, fiecare fisier are doua copii pe noduri distincte, iar un nod este coordonator si tine metadatele. Cerintele, modelul de date, scenariul demonstratiei si schita protocolului sunt in docs/cerinte.md.

## Echipa

- Libotean Bogdan

## Necesar

- JDK 17 sau mai nou
- Maven 3.9 sau mai nou

## Compilare

Din directorul proiectului:

    mvn -q package

Clasele compilate ajung in target/classes.

## Pornire

Fiecare proces ruleaza in terminalul lui. Nodurile (cate un terminal pentru fiecare):

    java -cp target/classes ro.ubm.sd.node.StorageNode --id n1 --port 7001 --dir data/n1 --coordinator
    java -cp target/classes ro.ubm.sd.node.StorageNode --id n2 --port 7002 --dir data/n2
    java -cp target/classes ro.ubm.sd.node.StorageNode --id n3 --port 7003 --dir data/n3

Clientul (o comanda pe rulare):

    java -cp target/classes ro.ubm.sd.client.Client nodes
    java -cp target/classes ro.ubm.sd.client.Client put n1 fisier
    java -cp target/classes ro.ubm.sd.client.Client get n1 nume director_destinatie

Nodul se indica prin ID (n1), iar clientul ii afla adresa din anunturile multicast; daca nodul
nu este auzit in 3 secunde, comanda se opreste cu eroare. Se poate da si direct ca adresa:port
(de exemplu localhost:7001).

Comanda nodes gaseste coordonatorul prin multicast si ii cere lista nodurilor: ID, adresa, stare
(ACTIV, SUSPECT, CAZUT), de cand tace fiecare si rolul.

### Descoperirea nodurilor

Fiecare nod trimite la fiecare secunda HELLO;id;portTCP;nr;rol catre grupul UDP multicast 239.255.0.1,
portul 4446, si afiseaza in log fiecare nod nou descoperit. Pe calculatoare diferite, portul
4446/UDP trebuie permis in firewall.

### Detectarea nodurilor cazute

Mesajul HELLO este si heartbeat. Fiecare nod verifica la 100 ms de cand nu i-a mai auzit pe
ceilalti: dupa 2 secunde de tacere un nod devine SUSPECT, iar dupa 4 secunde CAZUT. Logul arata
doar schimbarile de stare. Nodul cazut ramane in lista.

Numarul nr creste cu fiecare HELLO si reincepe de la 1 la pornirea procesului. Cand un nod revine,
logul arata REPORNIT daca numerele au reinceput (procesul fusese oprit) sau A REVENIT daca ele
continua (nodul a fost doar blocat ori mesajele s-au pierdut).

### Argumente

| Proces | Argument | Semnificatie |
|---|---|---|
| StorageNode | --id | identificatorul nodului, de exemplu n1 |
| StorageNode | --port | portul pe care asculta nodul (1-65535) |
| StorageNode | --dir | directorul in care nodul pastreaza fisierele; se creeaza daca lipseste |
| StorageNode | --coordinator | optional; nodul porneste ca si coordonator (temporar, pana la alegerea prin Bully din Etapa 5) |

Nodul ramane pornit si asculta pe portul TCP (oprire cu Ctrl+C). Fisierul exista doar pe
nodul care l-a primit; replicarea vine intr-o etapa urmatoare.
