# Changelog

Tutte le modifiche rilevanti dello SDK saranno documentate in questo file.

## [Unreleased]

## [0.4.11] - 2026-11-30

### Changed

- **Log su una strada propria, spediti a gruppi.** I log hanno una coda da 1000 posti e un invio dedicato, separati da errori e metriche, e partono a gruppi fino a 100 per richiesta. Un rallentamento chiesto dal server sui log non blocca più gli errori. Con la coda dei log piena si scarta solo il log nuovo, con motivo `log_queue_full`. (CYPY-19)

## [0.4.10] - 2026-11-29

### Fixed

- **Dati strutturati fra virgolette nascosti anche nel testo.** In messaggi, log ed errori il valore sotto un nome sensibile fra virgolette, come `{"password": "hunter2"}`, anche citato o scritto con codici `\u`, diventa `"[FILTERED]"`. Un valore che non si chiude viene nascosto fino alla fine del testo. I nomi fra apici singoli non sono riconosciuti. (CYPY-24)

## [0.4.9] - 2026-11-29

### Fixed

- **Filtro dati sensibili rapido anche su testi senza spazi.** Una sequenza lunga di lettere, cifre, punti o trattini, come un codice, un hash o un blocco base64, non rallenta più la segnalazione di messaggi, log ed errori. I dati nascosti restano gli stessi di prima, compresi i nomi aggiuntivi in `filter_parameters`. (CYPY-18)
- **Breadcrumb enormi accorciate.** Il testo di una breadcrumb oltre 524.288 caratteri viene accorciato con i puntini quando è registrato, invece di essere filtrato per intero a ogni evento. (CYPY-18)

## [0.4.8] - 2026-11-20

### Fixed

- **Redirect solo sulla stessa origine.** Il transport conserva host, porta effettiva e protocollo dell'endpoint iniziale prima di reinviare body e autenticazione. Cambi di dominio (compreso `www.`), porta o protocollo e URL malformati vengono rifiutati senza retry, con motivo `redirect_rejected` e diagnostica priva di URL, credenziali e body. Restano consentiti percorsi relativi, porte predefinite equivalenti e redirect interni nelle configurazioni HTTP già supportate. Per un'origine diversa occorre configurare direttamente l'endpoint corretto. (CYPY-17)

## [0.4.7] - 2026-11-20

### Fixed

- **Memoria limitata per le chiamate HTTP ripetute.** Gli indirizzi senza chiamate recenti escono dall'elenco usato per riconoscere le chiamate ripetute, che tiene al massimo 1000 indirizzi scartando quelli usati meno di recente e, per ogni indirizzo, solo le chiamate che servono a riconoscere la soglia. Ogni processo duplicato all'avvio riparte da un elenco vuoto e da un blocco nuovo. Soglia, finestra e contenuto dell'avviso restano invariati. (CYPY-20)

## [0.4.6] - 2026-11-20

### Fixed

- **Invii troppo grandi non più persi.** Il transport misura ogni invio in byte dopo `before_send`. Oltre 512 KiB toglie prima le parti meno utili e aggiunge `"truncated": true`; un invio entro il tetto parte identico a prima. Gli errori perdono, nell'ordine, cronologia più vecchia, richiesta, utente e contesti dell'applicazione, extra, tag, frame più esterni e infine testo. I log perdono gli attributi e poi accorciano il messaggio. Le metriche perdono i campi personalizzati e poi accorciano i testi liberi. Il taglio avviene sempre tra caratteri interi. Se nemmeno i campi obbligatori stanno sotto il tetto, l'invio viene scartato con il motivo `payload_too_large` sul logger `closeyourit`. (CYPY-25)
- **Testi enormi accorciati prima del filtro dati sensibili.** Messaggi, log e testo degli errori oltre 524.288 caratteri vengono tagliati prima del filtro. Un testo così lungo non potrebbe comunque stare nel tetto, quindi chi resta sotto il tetto non vede differenze. (CYPY-25)

## [0.4.5] - 2026-11-20

### Fixed

- **Le chiamate di segnalazione non sollevano più eccezioni.** `capture_exception`, `capture_message`, `log`, `add_breadcrumb`, `measure`, le metriche e `record_usage`/`used` scartano un dato inutilizzabile (messaggio vuoto, etichetta vuota, durata non valida, guasto interno) con un avviso sul logger `closeyourit` e restituiscono lo stesso risultato vuoto della libreria spenta. `measure` con etichetta vuota esegue l'operazione senza misurarla; gli errori dell'operazione misurata arrivano intatti all'applicazione. Un errore il cui testo non si legge viene inviato con un testo di ripiego che ne riporta il tipo. Nemmeno un filtro o un handler dell'applicazione che fallisce sul logger `closeyourit` può far uscire un errore da queste chiamate. (CYPY-23)

## [0.4.4] - 2026-11-20

### Fixed

- **Errori dei processi figli non più persi.** Un processo figlio avviato con `multiprocessing` che segnala un errore e termina subito lo spedisce prima di chiudersi, attendendo al massimo 2 secondi. Per processi copiati a mano, Celery prefork e server come gunicorn o uWSGI la guida consiglia `client.flush()` a fine lavoro. (CYPY-21)

## [0.4.2] - 2026-10-25

### Changed

- **Sorgente pubblico a ogni rilascio.** Ogni versione stabile pubblica il codice dello SDK su `bussolabs/closeyourit-python-community`, dopo il controllo di credenziali e indirizzi interni. (CYRA-1054)

## [0.4.1] - 2026-10-07

### Fixed

- **Contesti degli errori mascherati.** I dati passati a `capture_exception` con `contexts` seguono lo stesso filtro delle chiavi sensibili del resto del payload, anche se annidati. (CYPY-16)
- **Avviso per endpoint http remoto.** Fuori da production un endpoint `http://` su un host diverso da localhost produce un avviso sul logger `closeyourit`; production continua a rifiutarlo. (CYPY-16)

## [0.4.0] - 2026-10-04

### Added

- **Query Django osservabili su richiesta.** Monitoraggio opt-in di query lente, N+1 e conteggi, con isolamento sync/async, streaming e rimozione reversibile degli hook. (CYRA-970)
- **Adapter FastAPI e Starlette.** Errori, metriche e template di rotta seguono streaming e background task, con scope isolato e installazione reversibile. Gli input degli errori di validazione non vengono inviati. (CYRA-971)
- **Contesto dei tentativi Celery.** Il contesto job v1 separa durata, attesa e ritardo programmato. `lifecycle_logs`, spento per default, registra gli esiti osservati senza argomenti o risultati. (CYRA-972)

### Fixed

- **Commenti SQL annidati protetti.** Il fingerprint elimina anche i commenti annidati prima di costruire la telemetria, evitando che i loro valori restino visibili.
- **Licenza nel pacchetto.** Wheel e distribuzione sorgente includono la licenza MIT e i relativi metadati. (CYRA-915)

## [0.3.3] - 2026-10-01

### Changed

- **Manutenzione interna.** Commenti e test sono in inglese e i controlli automatici girano senza cache condivisa. Per chi usa la libreria non cambia niente.

## [0.3.2] - 2026-09-14

### Fixed

- **I controlli automatici tornano a girare su ogni proposta di modifica.** Le verifiche erano ferme e le modifiche passavano senza prova. Ora ogni proposta viene controllata prima di essere unita. (CITM-8)

## [0.3.1] - 2026-09-07

### Fixed

- **La credenziale citata in un errore non parte più in chiaro** (CYPY-15): quando un messaggio
  riporta un header di accesso, viene nascosto anche il valore dopo `Bearer`, non solo il tipo di
  autenticazione. Il testo diagnostico attorno resta leggibile.

## [0.3.0] - 2026-09-03

### Added

- **Telemetria d'uso delle funzioni** (CYPY-13): le applicazioni Python compaiono nella pagina d'uso e
  in `cyi usage list`, con rotte e task registrati da soli e `client.used("chiave")` per il resto.
  Spenta per default, si accende con `CLOSEYOURIT_USAGE_ENABLED`.

### Changed

- **La presentazione non promette più funzioni che non ci sono** (CYPY-14): il README dice che i
  quattro client CloseYourIt non fanno le stesse cose e rimanda alla tabella di parità in
  `closeyourit-docs`, rilevazione datata di cosa c'è dove.

## [0.2.2] - 2026-08-24

### Fixed

- La pubblicazione sull'archivio pubblico non viene più rifiutata: il pacchetto dichiara i
  metadati nella forma corrente e lo strumento che li controllava, dentro l'azione di pubblicazione,
  era fermo a una versione che non la conosceva. La 0.2.1 si era fermata lì e non è mai arrivata
  sull'archivio; questa versione la porta con sé.

## [0.2.1] - 2026-08-24

### Fixed

- Il flusso di pubblicazione non produce più un giro muto sul tag di prova (CYPY-12): qui un canale di
  prova non esiste, e la macchina che pubblica si svegliava lo stesso, non eseguiva niente e non
  falliva — dall'esterno identico a un rilascio riuscito. Ora il giro finisce rosso e la riga dice
  quale tag ha ricevuto e che questo repository pubblica soltanto tag stabili.

## [0.2.0] - 2026-08-01

### Added

- Rilevamento automatico della release dalle variabili d'ambiente di deploy/CI (CYPY-10): senza
  `CLOSEYOURIT_RELEASE` impostata a mano le segnalazioni partivano senza release, e i casi già risolti
  riaprivano come regressione. Ora si preferisce il tag semver (`APP_GIT_TAG`, `GIT_TAG`), poi lo short SHA
  da `KAMAL_VERSION`, `GIT_SHA`, `GIT_REVISION`, `SOURCE_VERSION`, `HEROKU_SLUG_COMMIT`. Nessun subprocess
  git. `CLOSEYOURIT_RELEASE` e il valore passato a mano mantengono la precedenza. Allineato a
  CloseYourIt-Ruby.

### Fixed

- L'SDK avvisa nei log quando si disattiva o perde eventi (CYPY-11): configurazione non valida, coda piena
  e spedizioni fallite venivano solo contate in `TransportStats`, che nessun modulo legge — l'SDK diventava
  muto e indistinguibile da "nessun errore". Ora c'è un logger diagnostico condiviso
  (`logging.getLogger("closeyourit")`, lo stesso nome che `CloseYourItHandler` già filtra, quindi mai
  ri-catturato) che emette un avviso una sola volta con il motivo della disattivazione.

## [0.1.0] - 2026-07-13

### Added

- Scaffold Python tipizzato con test, coverage, lint, type check e build del package.
- Pipeline di pubblicazione PyPI tramite Trusted Publishing OIDC, senza token permanenti.
- Configurazione immutabile e fail-safe con validazione delle credenziali server-side.
- Scope isolato per task e thread, snapshot immutabili e scrubbing PII ricorsivo.
- Builder tipizzati per errori, messaggi, log strutturati e metriche performance.
- Client con sampling deterministico, breadcrumb limitati e protocollo di sink sostituibile.
- Transport HTTP asincrono con coda limitata, retry, diagnostica, flush, shutdown e fork safety.
- Handler `logging` e hook reversibili per errori non gestiti di sys, threading e asyncio.
- Contratto golden ingest vendorizzato con schema, fixture, matrice HTTP, lock e checksum.
- Middleware WSGI/ASGI e adapter Django/Flask con scope isolato, streaming e privacy-by-default.
- Integrazioni opzionali e reversibili per Requests, HTTPX sync/async e SQLAlchemy, con URL e SQL
  privati per default, slow/repeated HTTP, query lente, conteggio query e rilevazione N+1.
- Extra Celery con signal reversibili, metriche task/coda e capture fail-safe di failure, retry e
  revoche senza acquisire argomenti o risultati.
