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

## Teste

Testele JUnit ruleaza la fiecare mvn -q package; daca unul esueaza, compilarea se opreste. Separat:

    mvn test

- ProtocolTest: antetul cu spatii in nume, citirea exacta a octetilor si checksum-ul, conexiunea intrerupta.
- FileTableTest: nume ocupat, COMMIT, ABORT, refacerea tabelei din copiile raportate, fisier sters.

Testul de integritate (RNF-01), cu nodurile pornite:

    bash scripts/test-integritate.sh

Incarca 20 de fisiere aleatoare, le descarca, compara sumele SHA-256, apoi le sterge din sistem.

## Pornire

Toate cele trei noduri, cu o singura comanda (pe Windows, din Git Bash):

    bash scripts/start-local.sh

Ctrl+C le opreste pe toate. Nodurile se pot porni si separat, cate un terminal pentru fiecare:

    java -cp target/classes ro.ubm.sd.node.StorageNode --id n1 --port 7001 --dir data/n1
    java -cp target/classes ro.ubm.sd.node.StorageNode --id n2 --port 7002 --dir data/n2
    java -cp target/classes ro.ubm.sd.node.StorageNode --id n3 --port 7003 --dir data/n3

Clientul:

    java -cp target/classes ro.ubm.sd.client.Client

    sd> nodes
    sd> put "raport final.pdf"
    sd> get "raport final.pdf" out
    sd> ls
    sd> rm "raport final.pdf"
    sd> exit

Ghilimelele sunt necesare doar la numele cu spatii. O eroare este afisata, iar clientul asteapta
urmatoarea comanda. Pentru scripturi, o comanda se poate da si ca argument, caz in care clientul se
opreste dupa ea (cod de iesire 1 la eroare):

    java -cp target/classes ro.ubm.sd.client.Client put fisier

Clientul asculta grupul multicast cat timp este pornit, deci gaseste singur si coordonatorul ales dupa o
cadere. Daca nu aude niciun coordonator in 6 secunde, comanda se opreste cu eroare.

La put, coordonatorul alege doua noduri (ALLOCATE), clientul trimite fisierul direct primului nod (PUT), acesta il copiaza pe al doilea (REPLICATE), apoi confirma ambele copii la
coordonator (COMMIT). La get, coordonatorul spune pe ce noduri este fisierul (LOCATE), iar clientul
il descarca direct de la primul (GET). Daca acesta nu raspunde sau checksum-ul difera, incearca a
doua copie.

Nodurile ACTIV primesc fisierele pe rand (round-robin): nodul la rand si urmatorul din lista. Cu mai
putin de doua noduri ACTIV, put este refuzat. La fel pentru un nume existent sau un fisier peste 1 GB.

Daca una dintre copii esueaza, clientul elibereaza numele (ABORT) si reia incarcarea cu alte noduri,
de cel mult 3 ori. Daca clientul este oprit in timpul incarcarii, numele se poate folosi din nou dupa
60 de secunde.

Comanda ls afiseaza fisierele din tabela coordonatorului, fara sa contacteze nodurile. Comanda rm
sterge ambele copii, apoi intrarea din tabela. Daca un nod este CAZUT, fisierul dispare din tabela si
numele se poate refolosi, iar copia de pe el este stearsa cand nodul revine.

Comanda nodes cere coordonatorului lista nodurilor: ID, adresa, stare
(ACTIV, SUSPECT, CAZUT), de cand tace fiecare, cate fisiere are si rolul.

### Alegerea coordonatorului

Coordonatorul se alege cu algoritmul Bully: castiga nodul pornit cu cel mai mare ID. La pornire,
fiecare nod trimite ELECTION nodurilor cu ID mai mare. Daca niciunul nu raspunde OK in 500 ms, nodul
devine coordonator si trimite COORDINATOR celorlalte. Daca primeste OK, asteapta 2 secunde mesajul
COORDINATOR, apoi reia alegerea. Un nod cu ID mai mare pornit ulterior preia rolul.

Alegerea porneste si cand coordonatorul devine CAZUT; caderea altui nod nu cere o alegere. Un
coordonator blocat este inlocuit, iar cand isi revine isi reia rolul.

Rolul apare si in HELLO; asa afla clientul cine este coordonatorul. Daca doua noduri se declara
simultan coordonator, cel cu ID mai mare reia alegerea si ramane singurul.

Timpul de realegere (RNF-05, cel mult 10 s), cu 3 noduri pe acelasi calculator si n3 oprit cu
kill -9, in 6 masuratori: intre 3,7 si 4,6 s de la oprire pana cand n1 afla ca n2 este coordonator,
in medie 4,1 s. Detectarea caderii (RNF-03, cel mult 5 s) dureaza intre 3,2 si 4,1 s. Restul de
aproximativ 0,5 s este asteptarea raspunsului de la n3. O alegere foloseste 5 mesaje: 3 ELECTION,
1 OK si 1 COORDINATOR.

### Refacerea listei de fisiere

Coordonatorul tine lista fisierelor doar in memorie. Cand un nod preia rolul, isi citeste fisierele
.meta, cere fiecarui nod ACTIV lista lui (INVENTORY) si reface tabela; un nod aparut mai tarziu este
citit cand este descoperit. Pana la sfarsitul refacerii, comenzile asteapta cel mult 2,5 secunde, apoi
primesc eroare. In ls apar doar copiile de pe nodurile care au raspuns.

Daca doua fisiere au acelasi nume, in lista ramane cel cu mai multe copii.

### Curatarea copiilor ramase

La rm, toate nodurile pornite noteaza ID-ul sters in sterse.txt, in directorul lor. Coordonatorul
citeste aceste liste odata cu fisierele (INVENTORY): cand un nod revine, copiile fisierelor sterse intre
timp sunt sterse de pe el. Citirea se repeta la 30 de secunde, pentru copiile ramase din incarcari esuate.
Un fisier necunoscut, dar care nu apare in nicio lista de sterse, nu este sters, ci adaugat in tabela.

La pornire, fiecare nod sterge fisierele .part ramase din transferuri intrerupte.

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

### Adaugarea unui nod la rulare

    java -cp target/classes ro.ubm.sd.node.StorageNode --id n4 --port 7004 --dir data/n4

Nodul nou apare in nodes si primeste fisiere la urmatoarele incarcari; fisierele vechi nu se muta.
La pornire, fiecare nod asculta grupul 2 secunde: daca ID-ul lui este folosit de alt nod, se opreste
cu eroare. La fel daca portul este ocupat.

### Testul de debit

Cu nodurile pornite:

    java -cp target/classes TestDebit.java

Testul incarca in paralel 10 fisiere de 100 MB, afiseaza timpul total si debitul, apoi sterge
fisierele. Sunt necesare cel putin doua noduri.

Rezultate dinainte de replicare, cand un fisier avea o singura copie, cu toate procesele pe acelasi calculator (3 masuratori pentru fiecare configuratie):

| Noduri | Debit (MB/s) | Media |
|---|---|---|
| 1 | 257, 256, 256 | 256 |
| 3 | 251, 254, 273 | 259 |

Debitul nu creste, desi fisierele se impart 4/3/3: clientii si nodurile folosesc acelasi disc si
acelasi procesor. Scalarea trebuie masurata cu nodurile pe calculatoare diferite.

In retea, fiecare calculator porneste un nod cu ID propriu, iar testul se ruleaza de pe un calculator
fara nod. Calculatoarele trebuie sa fie in aceeasi retea locala, cu multicast permis, iar in firewall
trebuie deschise portul 4446/UDP si portul TCP al fiecarui nod.

### Configurare

Grupul multicast, portul lui, timpii si directorul jurnalelor sunt in sd.properties, cu explicatii pentru
fiecare. Nodurile si clientul citesc fisierul la pornire, din directorul curent, deci comenzile se dau din
directorul proiectului. O modificare nu cere recompilare, doar repornirea proceselor. Fisierul trebuie sa
fie acelasi pe toate calculatoarele. Daca lipseste o setare, procesul se opreste cu eroare. Timpii din
acest document sunt cei din sd.properties.

### Jurnale

Fiecare nod scrie aceleasi mesaje pe ecran si in logs/ID.log, de exemplu logs/n1.log. Fiecare linie incepe cu
ora la milisecunda si cu ID-ul nodului. La repornire, liniile noi se adauga la sfarsitul fisierului.

### Argumente

| Proces | Argument | Semnificatie |
|---|---|---|
| StorageNode | --id | identificatorul nodului: n urmat de un numar, de exemplu n1 |
| StorageNode | --port | portul pe care asculta nodul (1-65535) |
| StorageNode | --dir | directorul in care nodul pastreaza fisierele; se creeaza daca lipseste |

Nodul ramane pornit si asculta pe portul TCP (oprire cu Ctrl+C). Fisierul se
salveaza in directorul nodului sub ID-ul lui (UUID), alaturi de UUID.meta cu numele, dimensiunea si
checksum-ul. Aceleasi doua fisiere exista si pe nodul cu a doua copie.

Din fisierele .meta se reface lista fisierelor dupa schimbarea sau repornirea coordonatorului.
