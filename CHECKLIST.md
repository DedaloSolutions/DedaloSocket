# Checklist DedaloSocket

Obiettivo: correggere i bug e pubblicare il progetto come open source, da portfolio.

Analisi del 28/12/2026 sui commit `cac73e4` (server) e `8b7e217` (client), prima dell'unione dei repository, con Node 26.

- **[R]** riprodotto eseguendo il codice
- **[L]** individuato leggendo il codice, da confermare con un test

Per ogni bug: prima un test che lo riproduce, poi la correzione.

Abbreviazioni: **Socket** = `packages/socket/src/classes/socket.class.ts`, **Client Node** = `packages/socket/src/classes/client.class.ts`, **Client browser** = `packages/socket-client/src/classes/client.class.ts`.

## 1. Bug critici

Nei primi due casi un client remoto può terminare il processo del server.

- [x] **[R] Un messaggio non valido fa cadere il server.** `receive()` è asincrona e nessuno ne gestisce gli errori. Bastano un JSON non valido, un frame binario vuoto o un evento di nome `constructor` (`handlers` è un oggetto normale ed eredita le proprietà di `Object`).
  - Gestire gli errori di `receive()`, chiudendo la connessione con un codice adeguato (1002 o 1007)
  - Usare una `Map` per gli handler, in tutte e tre le classi
  - Applicare la stessa gestione degli errori ai due client **[L]**
- [x] **[R] Un errore in un handler dell'utente fa cadere il server.** Va intercettato e notificato con l'evento `error`. Decidere cosa riceve chi attende una risposta: oggi il protocollo non prevede risposte di errore.
- [x] **[R] I messaggi divisi in più pacchetti TCP non vengono ricomposti.** Socket e Client Node (qui **[L]**) presumono che ogni evento `data` contenga frame completi. Serve un buffer che accumuli i dati fino al frame intero.
- [x] **[R] I messaggi del server da 64 KB in su sono corrotti.** In `send()` di Socket la lunghezza usa `>>`, che lavora su 32 bit: per 70.006 byte invia `0001117600011176`. Usare `writeBigUInt64BE`, come già fa il Client Node.
- [x] **[L] Nessun limite alla dimensione dei messaggi.** Aggiungere `maxPayload` insieme al buffer del punto precedente, altrimenti un client può esaurire la memoria.

## 2. Bug importanti

- [x] **[R] I messaggi frammentati non sono supportati.** Il bit FIN viene letto ma ignorato: il primo frammento è trattato come messaggio completo e fa cadere il server. Gestire FIN e opcode `0x0`.
- [x] **[R] I messaggi arrivati insieme all'handshake vanno persi.** In Socket il `return` dopo l'handshake salta il resto del buffer. Lo stesso accade negli altri `return` di `receive()` **[L]**.
- [x] **[R] `disconnect()` non disconnette davvero.** Con `reconnectTimeout` impostato, entrambi i client si riconnettono anche dopo una chiusura volontaria. Distinguere chiusura volontaria e caduta, e annullare la riconnessione in attesa.
- [x] **[R] Il Client browser genera un errore non gestito quando fallisce una riconnessione.** Manca il `catch` su `this.connect()` in `onclose`; in Node termina il processo.
- [x] **[R] `connect()` del Client Node può restare in attesa per sempre**, se il server chiude senza rispondere all'handshake. Gestire `close` ed `error` in questa fase e aggiungere un timeout.
- [x] **[R] Le connessioni che non completano l'handshake restano in `Server.sockets`.** Socket non ascolta `close` / `end` del socket TCP e il ping parte solo dopo l'handshake. Aggiungere gli ascoltatori e un timeout per l'handshake.
- [x] **[R] Nell'evento `connection` il socket non è ancora utilizzabile.** Lo stato è ancora `handshake`, `socket.handshake` è `undefined` ed `emit()` fallisce. Impostare dati e stato prima di sollevare l'evento, poi togliere l'attesa con `setInterval` dagli esempi.
- [x] **[L] `connect()` può terminare prima che lo stato sia `open`.** Riguarda soprattutto il Client browser, che risolve all'apertura del WebSocket e non al termine dell'handshake. Nel Client Node dipende dai tempi di arrivo dei dati.
- [x] **[R] Le risposte si scambiano oltre 255 richieste in attesa.** L'id è di un byte e viene riutilizzato anche se occupato. Portarlo a 4 byte, oppure rifiutare le richieste quando gli id sono finiti.
- [x] **[R] Un handler lento blocca i messaggi arrivati nello stesso pacchetto**, elaborati solo al suo termine. Con 300 richieste e un handler da 300 ms quasi tutte vanno in timeout. Separare la lettura dei frame dall'esecuzione degli handler.
- [x] **[R] `emit()` può restare in attesa per sempre** se la connessione cade mentre il buffer TCP è pieno, perché attende l'evento `drain`. Trovato durante la correzione dei punti precedenti.
- [x] **[R] Chiamare `connect()` due volte chiude la connessione attiva** nel Client Node, mentre nel Client browser abbandona quella in corso senza terminarne la promise. Trovato durante la correzione dei punti precedenti.

## 3. Conformità al protocollo e bug minori

- [x] **[L]** Il server non verifica metodo, `Upgrade`, `Connection` e `Sec-WebSocket-Version`, e accetta frame non mascherati
- [x] **[L]** Il frame di chiusura del Client Node non è mascherato, come invece richiede la RFC 6455
- [x] **[L]** L'header `Host` del Client Node non contiene la porta
- [x] **[L]** `disconnect()` guarda solo il primo dato ricevuto: se è un altro messaggio, la promise fallisce
- [x] **[L]** Il timer di `disconnect()` non viene annullato dopo la chiusura
- [x] **[L]** La ragione di chiusura non è limitata a 123 byte
- [x] **[L]** `pendingRequests` non viene svuotato dopo la risposta: una risposta doppia richiama due volte il callback
- [x] **[L]** Il pong del Client Node contiene byte superflui (`5 + data.length`)
- [x] **[L]** Manca un modo per rifiutare una connessione in base a `Origin` o ai dati di handshake: il valore restituito dagli handler di `handshake` è ignorato

## 4. Build e strumenti

- [x] **[R] Il pacchetto ESM non funziona:** l'import fallisce con `ERR_MODULE_NOT_FOUND`, perché mancano le estensioni `.js` e un `package.json` con `"type": "module"` in `dist/esm`. Dedalo Server risolve con `ci/esm.ts`
- [x] **[R] ESLint non analizza alcun file:** `eslint.config.mjs` usa il vecchio formato. Riscriverlo in formato flat
- [x] **[R] Dipendenze di sviluppo vulnerabili:** 19 segnalazioni di `npm audit` per pacchetto, di cui 2 critiche. Ripetere il controllo dopo la pulizia
- [ ] **Rimandato:** offuscamento (`javascript-obfuscator` e script `obfuscate`). Per ora resta: non rimuoverlo senza conferma
- [x] Rimuovere `ci/deploy` e lo script `publish`, che faceva push su un altro repository
- [x] Rimuovere le dipendenze inutilizzate (`supertest`, `@types/ws`)

## 5. Test

Oggi c'è solo un "Hello world", con copertura allo 0%.

- [ ] Un test di regressione per ogni bug delle sezioni 1 e 2
- [ ] Lettura e scrittura dei frame: lunghezze 125, 126, 65535 e 65536, maschera, dati ricevuti un byte alla volta
- [ ] Integrazione server con Client Node e Client browser: eventi, risposte, timeout, ping, riconnessione
- [ ] Interoperabilità a livello di protocollo con la libreria `ws`, solo come dipendenza di sviluppo
- [x] Prova del pacchetto compilato, con `import` e `require`

## 6. Pubblicazione open source

### Decisioni prese
- [x] **Titolarità:** confermata, si può passare a MIT
- [x] **Nome:** `@dedalosolutions/socket` e `@dedalosolutions/socket-client`
- [x] **Repository:** uno solo, con workspace npm e cronologia di entrambi
- [x] **Email nei commit:** può diventare pubblica

### Da fare
- [ ] Sostituire la licenza proprietaria con MIT, in `LICENSE` e nel campo `license` (oggi `UNLICENSED`)
- [ ] Completare i `package.json`: descrizione, parole chiave, `engines`, `files`, URL del repository
- [x] Rinominare pacchetti e cartelle in base ai nuovi nomi
- [x] Togliere `.DS_Store` da git e aggiungerlo a `.gitignore`, insieme a `coverage`
- [ ] Spostare gli `index.ts` dimostrativi in una cartella `example`
- [x] Estrarre il codice duplicato tra Socket e Client Node (lettura e scrittura dei frame, eventi, richieste) in moduli comuni
- [ ] Scrivere il README in inglese:
  - scopo dichiarato: progetto didattico; in produzione usare `ws` o Socket.IO
  - nessuna compatibilità con Socket.IO
  - installazione ed esempio minimo per server e client
  - schema del protocollo: tipi di messaggio, id, handshake, ping
  - scelte tecniche e limiti noti
- [ ] Aggiungere una GitHub Action con lint, test e build
- [ ] Ripetere la ricerca di credenziali nella cronologia con uno strumento dedicato, come `gitleaks` (una prima ricerca per parole chiave non ha trovato nulla)
- [ ] Rendere pubblico il repository, con descrizione, argomenti e una prima release

## Ordine consigliato

1. Pulizia degli strumenti (decisioni e unione dei repository già fatte)
2. Moduli comuni per i frame, con i relativi test
3. Bug critici, poi importanti, poi minori
4. README, CI e pubblicazione
