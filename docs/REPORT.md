# Anti-Interrupt: arbitraż głosu w wideokonferencji na Cassandrze bez LWT

Sprawozdanie z projektu zaliczeniowego. Opisuje problem, architekturę, schemat bazy, argumentację
każdego założenia (A1–A6) wraz z wynikami pomiarów, ograniczenia i zagrożenia trafności. Instrukcja
uruchomienia w laboratorium i scenariusz pokazu są w [LAB.md](LAB.md). Pełny opis projektowy
(wymagania, protokoły, decyzje) jest w [PROJECT.md](../PROJECT.md).

Wszystkie liczby poniżej pochodzą z runów na klastrze `docker compose` (3 węzły `cassandra:4.1`,
RF = 3, heap 128 MB, jeden laptop z 12 rdzeniami) z dnia 2026-12-18. Artefakty każdego runu
(`summary.json`, `audit.json`, logi, `faults.ndjson`, `nodetool`) leżą w `runs/<run_id>/`. To nie
jest środowisko laboratoryjne; patrz §8.

---

## 1. Wprowadzenie

W wideokonferencji kilka osób zaczyna mówić prawie jednocześnie. System „anti-interrupt” ma w takiej
chwili przyznać głos **dokładnie jednej** osobie, a pozostałe ustawić w kolejce, oraz przez cały czas
przyjmować telemetrię akustyczną od każdego uczestnika (100 ramek/s na osobę).

Wymagania przyjęte w projekcie są celowo nieprzyjazne dla Cassandry:

- **bez lekkich transakcji (LWT, `IF NOT EXISTS`, `SERIAL`)**: wzajemne wykluczanie trzeba zbudować
  na zwykłych zapisach i odczytach z kworum;
- **bez `DELETE`** na stanie przydziału głosu (zegary klientów mogą się różnić o ±60 s);
- **bez `ALLOW FILTERING`** w ścieżce domenowej;
- dużo zapisów (100 Hz × uczestnik), liczniki, które nie są idempotentne, i audyt dokładny co do
  ramki.

Każde z sześciu założeń A1–A6 (§4) to jedna taka trudność: najpierw ją wywołujemy, potem pokazujemy,
jak schemat i protokół sobie z nią radzą, i mierzymy wynik.

## 2. Architektura

```
  maszyna 1                maszyna 2                maszyna 3
┌──────────────┐        ┌──────────────┐        ┌──────────────┐
│ anti-interrupt│        │ anti-interrupt│        │ anti-interrupt│   klient = proces Go,
│ agent         │        │ agent         │        │ agent         │   wszyscy uczestnicy
│ (N pokoi × M  │        │ --client-id 2 │        │ --client-id 3 │   jego pokoi
│  uczestników) │        │              │        │              │
└──────┬───────┘        └──────┬───────┘        └──────┬───────┘
       │   CQL, sterownik token-aware (bez proxy, bez serwera pośredniego)
       ▼                       ▼                       ▼
┌───────────────────────────────────────────────────────────────┐
│ Cassandra: 3 węzły, keyspace anti_interrupt, RF = 3             │
└───────────────────────────────────────────────────────────────┘
       ▲
       │ po runie: anti-interrupt audit --run-dir runs/<run_id>
```

- **Jeden plik binarny** `anti-interrupt` z podkomendami: `migrate` (schemat), `agent` (klient,
  jeden run i koniec), `audit` (sprawdzenie runu w bazie), `table` (zestawienie wyników).
- **Klient pisze bezpośrednio do Cassandry** (decyzja D1/D2 w PROJECT.md). Proxy albo centralny
  arbiter zniekształciłby obciążenie, które mamy mierzyć, i byłby pojedynczym punktem awarii.
- **Wiele maszyn**: klienci z tym samym `--run-id` i `--start-at` grają w tych samych pokojach
  (identyfikator pokoju zależy tylko od runu), ale ich użytkownicy mają w identyfikatorze
  `--client-id`, więc się nie pokrywają. O ten sam głos rywalizują więc procesy z różnych maszyn.
- **Ścieżki w kliencie**: generator ramek (jeden zegar 100 Hz na proces) → kolejka → writer
  (8 workerów, paczki po 10 ramek lub 25 ms) → `audio_telemetry`; dla każdego uczestnika pętla
  „myśl / spróbuj przejąć głos / mów / oddaj” przez arbitra (`internal/arbiter`); rozliczenia tur
  w `internal/accounting`.
- **Wynik runu**: `runs/<run_id>/<client_id>/summary.json` z licznikami, percentylami opóźnień,
  błędami według rodzaju (`unavailable`, `timeout`, `no_host`, `other`) i lokalną wyrocznią „jeden
  zwycięzca na turę”. `audit` łączy summary wszystkich klientów i porównuje je z zawartością bazy.

## 3. Schemat bazy

Schemat jest w migracjach `cql/001…008` (stosowanych przez `anti-interrupt migrate`), a w jednym
pliku w `schema.cql` (generowany przez `make schema`). Keyspace: `SimpleStrategy`, RF = 3.

| Tabela | Klucz główny | Do czego | Dlaczego taki klucz |
|---|---|---|---|
| `audio_telemetry` | `((room_id, minute_bucket), frame_ts DESC, user_id)` | ramki 100 Hz, `USING TTL 600` | partycja ograniczona w czasie (jedna minuta pokoju); TTL zamiast `DELETE` (A1) |
| `floor_claims` | `((room_id), turn_seq DESC, priority_tier, claim_ts, user_id)` | zgłoszenia do głosu, statusy `CLAIMING/SPEAKING/QUEUED/RELEASED` | kolejność klastrowania **jest** regułą rozstrzygania: w obrębie tury wygrywa pierwszy wiersz (A2); każda tura to nowa współrzędna `turn_seq`, więc nic nie trzeba kasować (A3) |
| `floor_heartbeats` | `((room_id), turn_seq, user_id)`, `default_time_to_live = 2` | „mówca żyje” co 500 ms | martwa tura wygasa sama po 2 s, bez `DELETE` (A3) |
| `completed_speech_turns` | `((room_id, user_id), turn_id)` | dokładny rejestr tur (ledger), `turn_id` = UUID | zapis idempotentny, można go bezpiecznie ponawiać (A5) |
| `room_call_counters` | `((room_id), user_id)`, kolumny `counter` | liczniki na żywo: ramki mowy, próby przerwania, wyciszenia | najlepszy wysiłek, CL = ONE, bez ponawiania (A5) |
| `room_active_state` | `room_id` | stan mówcy jako jedna komórka JSON | jedna komórka nie może się „rozedrzeć” (A4) |
| `room_active_state_naive` | `room_id` | ten sam stan w osobnych kolumnach | tylko do pokazania rozdartych wierszy (A4) |
| `active_room_by_user` | `user_id` | „w którym pokoju jest X” | zdenormalizowane wyszukiwanie bez `ALLOW FILTERING` (A6) |
| `speaker_profiles` | `((room_id), user_id)` | `list<double>` ostatnich próbek, `map<text,text>` urządzenia | kolekcje (A6) |

Poziomy spójności: zgłoszenia i odczyt zwycięzcy QUORUM, ledger QUORUM z ponawianiem, liczniki ONE
bez ponawiania, telemetria ONE (domyślnie) albo QUORUM (`--telemetry_concistency`), audyt QUORUM.

Ostatnie trzy tabele mają schemat i sprawdzanie w `audit`, ale **nikt jeszcze do nich nie pisze**
(§7).

## 4. Założenia A1–A6: problem, rozwiązanie, wynik

### A1. Telemetria 100 Hz

**Problem.** Partycja tylko po `room_id` rośnie bez końca i staje się gorąca; kasowanie starych ramek
zostawia tombstony.

**Rozwiązanie.** Klucz `((room_id, minute_bucket), …)`: pokój ma nową partycję co minutę. Retencja
przez `USING TTL 600`, bez `DELETE`. Zapisy w paczkach (10 ramek / 25 ms), idempotentne (ta sama
ramka ma ten sam klucz), ponawiane z wykładniczym odstępem. Każda ramka kończy jako potwierdzona,
nieudana albo odrzucona z kolejki; nic nie znika bez śladu (`unaccounted = 0`).

**Wynik (stress test, 1 klient, 4 pokoje, 100 Hz, 30 s, `runs/stress-20261218T151711Z.md`).**

| użytkowników na pokój | oferowane ramki/s | potwierdzone/s | % | odrzucone | zapis p50 / p99 | audit |
|---:|---:|---:|---:|---:|---:|---|
| 10 | 4 000 | 3 973 | 99,3 | 221 | 2,8 / 251 ms | ok |
| 10 (powtórka) | 4 000 | 3 867 | 96,7 | 3 041 | 2,2 / 206 ms | ok |
| 25 | 10 000 | 4 845 | 48,4 | 146 400 | 3,0 / 261 ms | ok |
| 50 | 20 000 | 4 219 | 21,1 | 441 610 | 1,9 / 282 ms | ok |
| 100 | 40 000 | 3 856 | 9,6 | 1 063 510 | 3,1 / 241 ms | ok |

- **Punkt nasycenia**: ok. 4–5 tys. potwierdzonych ramek/s, między 10 a 25 użytkownikami na pokój.
  Powyżej oferowane obciążenie rośnie, a potwierdzone nie; nadmiar jest odrzucany z kolejki klienta
  i policzony. Audit w każdym runie: zero utraconych potwierdzonych ramek.
- **Co ogranicza**: writer klienta, nie sama Cassandra. 8 workerów × 10 ramek przy średnim czasie
  zapisu paczki ok. 16 ms (mediana 3 ms, ale ogon p99 ok. 250 ms, prawdopodobnie pauzy GC przy
  heapie 128 MB) daje właśnie ok. 5 tys. ramek/s. Z `--batch-frames 50` klient doszedł do 6 tys./s;
  przy `--batch-frames 100` węzeł cass1 padł z `OutOfMemoryError`. W laboratorium Cassandra musi
  mieć większy heap.
- **Rozmiar partycji**: przy 10 użytkownikach i 100 Hz partycja minutowa ma 60 000 wierszy;
  największa partycja w tabeli miała 3,38 MB (`nodetool tablestats`), czyli ok. 56 B na wiersz.
  To szacunek, ale wynika z niego, że 100 MB (praktyczna granica) zostałoby przekroczone przy ok.
  300 użytkownikach na pokój przy 100 Hz. Kubełek czasowy ogranicza partycję w czasie, nie w
  rozmiarze.
- **Tombstony po TTL**: ramki wygasłe po 10 minutach zostają w SSTable jako tombstony aż do
  `gc_grace_seconds` (domyślnie 10 dni). Skutek widać w audycie (A6).

### A2. Jednoczesne zgłoszenia bez LWT

**Problem.** „Przeczytaj, czy wolne, potem zapisz” nie jest atomowe; przy ostatnim zapisie wygrywa
jeden, a drugi o tym nie wie.

**Rozwiązanie (write-wait-read).** Kandydat czyta najnowszą turę pokoju; jeśli jest wolna (albo
martwa), dopisuje własny wiersz zgłoszenia do tury `N+1` (QUORUM), czeka okno stabilizacji
Δt = 25 ms, czyta czołówkę tury (QUORUM) i jeśli jego wiersz jest pierwszy w kolejności
`(priority_tier, claim_ts, user_id)`, to mówi; inaczej czeka w kolejce. Kolejność wynika z klucza
klastrowania, więc wszyscy czytający widzą tego samego zwycięzcę. Zgłoszenia są tylko dopisywane,
nikt nie nadpisuje cudzego wiersza. Brak LWT, `DELETE` i `ALLOW FILTERING` pilnują testy, które
skanują kod CQL (`internal/cassandra/floor_test.go`, `internal/arbiter/heartbeat_test.go`).

**Wynik.**

| run | tur | tur z ≥ 2 kandydatami | kandydatów na turę | tur z wieloma zwycięzcami | przejęcie głosu p50 / p99 |
|---|---:|---:|---|---:|---:|
| `races`, 1 klient, 4×10 | 56 | 56 | 2–10 (14 tur z 10) | 0 | 59 / 115 ms |
| `collision` (wspólny `claim_ts`), 4×10 | 56 | 52 | 1–10 | 0 | 41 / 74 ms |
| `races`, 3 klientów, wspólny start, 4×5 każdy | 28 | 28 | 3–15 | 0 | – |
| two-down (2 z 3 węzłów wyłączone na 25 s) | 40 | – | – | 0 | – |

Audit (`floor_claims` przeczytane przy QUORUM) potwierdził w każdym runie: jeden zwycięzca na turę,
zwycięzca zgodny z regułą kolejności, przegrani zgodni z tym, co klienci zapisali. W trybie
`collision` wszyscy kandydaci mają ten sam `claim_ts`, więc o wyniku decyduje `user_id`.

### A3. Rozjechane zegary, bez `DELETE`

**Problem.** `DELETE` ze znacznikiem czasu z przyszłości zostawia tombstone, który przesłania
późniejsze zapisy aż ten czas minie (zakleszczenie „kasowania z przyszłości”).

**Rozwiązanie.** Każda tura ma nowy `turn_seq`; oddanie głosu to zapis `RELEASED` na własnym wierszu,
nie `DELETE`. Żywotność mówcy przez heartbeaty z TTL 2 s. Nieaktualność tury mierzy obserwator na
własnym zegarze monotonicznym (od chwili, gdy zobaczył turę zajętą bez heartbeatu), nigdy z
`claim_ts`, więc przesunięty zegar klienta nie skraca ani nie wydłuża okna 2 s.

**Wynik (`skew`, każdy uczestnik z losowym przesunięciem zegara w zakresie ±60 s, 4×10, 30 s).**
112 tur ukończonych (28 w każdym pokoju), `turn_seq` rośnie bez przerw, 0 przejęć martwej tury,
0 mówców z wygasłym heartbeatem, 0 tur z wieloma zwycięzcami, 0 błędów. Zakleszczenia nie było.

**Ograniczenie.** W obrębie jednej tury `claim_ts` z przyszłości wygrywa nieuczciwie (uczestnik z
zegarem +60 s jest „wcześniej” niż wszyscy). To świadoma konsekwencja znaczników czasu po stronie
klienta: poprawność (jeden zwycięzca) zostaje zachowana, sprawiedliwość nie.

### A4. Rozdarte wiersze przy sprzężonych kolumnach

**Problem.** Przy identycznym znaczniku zapisu Cassandra rozstrzyga konflikt osobno dla każdej
komórki, więc kolumny jednego wiersza mogą pochodzić od różnych pisarzy (np. `speaker_id` od A,
`inverse_gain_db` od B, łamiąc niezmiennik `noise + inverse = 0`).

**Rozwiązanie (zaprojektowane).** Tabela `room_active_state` trzyma cały stan w jednej komórce JSON;
`room_active_state_naive` ma osobne kolumny tylko po to, żeby pokazać problem. `audit` ma gotowe
sprawdzanie obu tabel z tego samego wejścia.

**Stan.** Pisarz tych tabel nie powstał (zwycięzca miał je zapisywać w kroku 6 protokołu). Audit
raportuje „not checked: no room_active_state rows”. Patrz §7.

### A5. Dynamiczny priorytet i liczniki, które nie są idempotentne

**Problem.** Licznik Cassandry to „odczytaj–zmień–zapisz” na replice; po timeoucie i ponowieniu
może policzyć dwa razy.

**Rozwiązanie.** Dwa tory: `room_call_counters` (na żywo, CL = ONE, agregowane raz na turę lub
sekundę, **bez** ponawiania) i `completed_speech_turns` (dokładny ledger z kluczem UUID, QUORUM,
ponawiany). Priorytet (`priority_tier`) liczy się z ledgera: moderator 1, poniżej średniej czasu
mówienia w pokoju 2, reszta 3 (`arbiter.Tier`).

**Wynik.**
- Ledger dokładny w każdym runie: liczba wierszy w bazie = liczba tur potwierdzonych klientom
  (np. `races` 56 = 56, `skew` 112 = 112, `fairness` 121 = 121).
- Przy dwóch wyłączonych węzłach 2 zapisy ledgera dostały timeout po stronie klienta („potentially
  executed: true”), a mimo to trafiły do bazy: 36 wierszy przy 34 potwierdzonych. To jest dokładnie
  problem nieznanego wyniku zapisu. Dzięki idempotentnemu kluczowi wiersz nie dubluje się, a audit
  przyjmuje liczbę wierszy między potwierdzonymi a potwierdzonymi plus nieudanymi i raportuje
  nadmiar jako `applied_after_err`.
- Różnica licznik vs ledger bez wstrzykiwanych timeoutów: +0,5–0,8 % ramek mowy (np. `races`
  4 971 vs 4 932). To efekt ziarnistości (licznik liczy ramki wygenerowane w czasie mówienia,
  ledger przelicza czas tury na ramki), nie podwójnego liczenia.

**Stan.** Tryb `timeout` (wstrzykiwanie timeoutów i świadome ponawianie liczników, żeby pokazać
dryf) nie powstał. Patrz §7.

### A6. Wyszukiwanie po wielu wymiarach i globalny audyt

**Problem.** Bez `ALLOW FILTERING` nie da się pytać po kolumnach spoza klucza; `COUNT(*)` jest
zawodny; paginacja po zakresach tokenów może zwrócić ten sam wiersz dwa razy na granicy stron.

**Rozwiązanie.** `audit` skanuje cały pierścień tokenów `audio_telemetry` (16 zakresów, strony po
1 000 wierszy, QUORUM) i trzyma zbiór widzianych kluczy, który usuwa duplikaty z granic stron.
Wynik porównuje z sumą potwierdzeń ze wszystkich `summary.json` runu: `no_loss`, `loss` (brakuje
potwierdzonych ramek) albo `unexpected` (są ramki, których nikt nie potwierdził).

**Wynik.**
- Duplikaty na granicach stron są realne: 4 000 z 63 980 przeczytanych wierszy (6,3 %) w `races`,
  16 000 z ok. 208 000 (7,7 %) w two-down. Bez deduplikacji audit zawyżyłby liczbę ramek o tyle.
- Gdy skan się kończy, liczba ramek zgadza się co do jednej: np. 3 klientów, 89 240 ramek w bazie =
  suma trzech summary; one-down 239 880 = 239 880.
- **Tombstony zatrzymują audyt.** Po stress teście (ok. 600 tys. ramek, które po 10 minutach
  wygasły) skan kolejnych runów kończył się błędem: Cassandra przerywa zapytanie, które przejdzie
  ponad 100 000 tombstonów (`tombstone_failure_threshold`), co widać w logu węzła. Audit oznacza
  wtedy wynik jako `inconclusive` z dolnym ograniczeniem liczby ramek; sprawdzenia A2 i A5 działają
  dalej, bo czytają inne tabele. Wniosek: audyt robić zaraz po runie (przed wygaśnięciem TTL
  poprzednich runów) albo na świeżym klastrze; trwała poprawka to krótsze `gc_grace_seconds` i
  `TimeWindowCompactionStrategy` dla `audio_telemetry` (dziś 10 dni i STCS).

**Stan.** Pisarze `active_room_by_user` i `speaker_profiles` oraz negatywne demo `ALLOW FILTERING`
nie powstały. Patrz §7.

## 5. Odporność na awarie i opóźnienia

Skrypt `scripts/failure-demo.sh` (`make fault-one`, `fault-two`, `fault-netem`) uruchamia klienta
na 60 s (`races`, 4×10), w 15. sekundzie wprowadza awarię, w 40. ją cofa, czeka na powrót węzłów i
dostarczenie hintów, robi audit. Czas każdego zdarzenia jest w `runs/<run_id>/faults.ndjson`.

| scenariusz | przejmowanie głosu | błędy claimów | telemetria (ONE) | audit zaraz po powrocie | audit po hintach |
|---|---|---|---|---|---|
| 1 węzeł w dół | działa | 0–78 `timeout` (zanim sterownik oznaczy węzeł jako martwy) | 0 straconych | `no_loss` | `no_loss` |
| 2 węzły w dół | pada szybko, wraca po powrocie węzłów | 378 `unavailable`, 382 `timeout` | 19 680 odrzuconych z kolejki | `loss`: 53 290 brakuje | `no_loss` |
| netem na cass2: 200 ± 50 ms, 5 % strat | działa wolniej (p99 1,4 s) | 100 `timeout` | 35 710 odrzuconych z kolejki, zapis p99 241 ms | `no_loss` | `no_loss` |

We wszystkich scenariuszach: 0 tur z wieloma zwycięzcami, klient nie zawisł i zakończył się kodem 0.

Wnioski:
- **QUORUM przy RF = 3 znosi jeden węzeł w dół**, przy dwóch odmawia (`Unavailable`) zamiast
  zwrócić niepewny wynik; to jest właściwe zachowanie dla arbitrażu.
- **Zapis ONE + odczyt QUORUM się nie pokrywają** (W + R = 1 + 2 ≤ RF): ramki potwierdzone przy ONE,
  gdy dwie repliki leżały, nie były widoczne w odczycie QUORUM, dopóki hinted handoff ich nie
  dostarczył (ok. 10 s). To spójność ostateczna w praktyce.
- **Jeden wolny węzeł szkodzi bardziej niż dwa martwe**: martwy węzeł sterownik szybko omija, a wolny
  dalej dostaje ok. 1/3 zapisów (routing token-aware) i blokuje workery writera. Lepiej działałyby
  krótszy timeout zapisu telemetrii albo speculative retry, czego nie badaliśmy.

## 6. Uruchomienie na kilku maszynach

Wymóg „uruchomienie na kilku węzłach” spełniają: wspólny `--run-id` (te same pokoje), różne
`--client-id` (różni użytkownicy), `--start-at` (wspólny start; zegary maszyn przez NTP) i
`audit --run-dir`, który łączy summary wszystkich klientów. Próba z 3 klientami na jednym laptopie:
28 tur, każda z 3–15 kandydatami z różnych klientów, 0 tur z wieloma zwycięzcami, 89 240 ramek
zgodnych z sumą summary. W tej próbie trzeci klient nie wygrał żadnej tury (19 / 9 / 0); procesy
dzieliły jeden CPU, więc trzeba to powtórzyć na osobnych maszynach w laboratorium. Instrukcja:
[LAB.md](LAB.md).

## 7. Czego nie zrobiliśmy (świadomie)

| Zakres | Stan | Konsekwencja dla wniosków |
|---|---|---|
| A4: pisarz `room_active_state` / `_naive` | schemat i sprawdzanie w `audit` są, pisarza brak | rozdartych wierszy nie pokazujemy pomiarem, tylko argumentem (§4 A4) |
| A5: tryb `timeout` (wstrzykiwanie timeoutów, ponawianie liczników) | brak | dryf liczników przy ponawianiu nie jest zmierzony; widać tylko naturalny przypadek nieznanego wyniku zapisu ledgera (two-down) |
| A6: pisarze `active_room_by_user`, `speaker_profiles`, demo `ALLOW FILTERING` | schemat jest | wyszukiwanie bez `ALLOW FILTERING` i kolekcje tylko w schemacie |
| Sprawiedliwość: maksymalny czas oczekiwania, rozkład tierów | summary podaje tylko odchylenie czasu mówienia na pokój | brak porównania `fairness` vs `random` |
| HTTP agent, orkiestrator, TUI, tabele `bench_*`, `report` | odrzucone (D13 w PROJECT.md) | uruchamianie na kilku maszynach ręczne (wspólny `--run-id`/`--start-at`) |

## 8. Zagrożenia trafności

- **Jeden host zamiast laboratorium.** Trzy węzły Cassandry i klient dzielą jeden laptop i jeden
  dysk; „sieć” to most Dockera. Opóźnienia są niższe niż w sieci laboratorium, a CPU jest wspólne,
  więc punkt nasycenia (4–5 tys. ramek/s) opisuje ten zestaw, nie Cassandrę jako taką.
- **Heap 128 MB.** Ustawiony dla stabilności na laptopie; ogon opóźnień (p99 ok. 250 ms) i OOM przy
  dużych paczkach to w dużej mierze jego skutek.
- **Klient jest wąskim gardłem telemetrii** (8 workerów, paczki po 10), więc sweep mierzy
  przepustowość całego toru klient–baza, nie samej bazy.
- **Okno 25 ms** to dolna granica opóźnienia przejęcia głosu i limit ok. 40 zgłoszeń/s na pokój.
- **Rywalizacja w `races`**: kandydat, który już widzi cudze zgłoszenie do otwartej tury, wycofuje
  się zamiast dołączyć, więc o turę ściga się tylko część uczestników (2–10 z 10 w pomiarze). Tury
  z jednym kandydatem nic nie dowodzą dla A2; raportujemy rozkład.
- **Przesunięcie zegara jest symulowane w kliencie** (`--offset`), nie przez zmianę czasu systemu.
- **Koperta audytu**: skan jest dokładny tylko, gdy się kończy; tombstony po TTL mogą go przerwać
  (§4 A6), a wtedy wynik jest dolnym ograniczeniem.
- **Krótkie runy** (30–60 s) i po jednym powtórzeniu: dwa runy z tą samą konfiguracją dały 221 i
  3 041 odrzuconych ramek, więc pojedyncze liczby mają spory rozrzut.
