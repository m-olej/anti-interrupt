# Laboratorium: runbook i scenariusz pokazu

Wyniki i argumentacja są w [REPORT.md](REPORT.md). Tu: jak to uruchomić w laboratorium i co pokazać.

## 1. Przygotowanie (przed zajęciami)

**Plik binarny.** Na maszynach w laboratorium nie trzeba mieć Go. Zbuduj statyczny plik raz i
skopiuj go na każdą maszynę:

```sh
# z Go:
CGO_ENABLED=0 go build -o anti-interrupt ./cmd/anti-interrupt
# bez Go, przez Dockera:
docker run --rm -v "$PWD":/src -w /src -e CGO_ENABLED=0 golang:1.27 go build -buildvcs=false -o anti-interrupt ./cmd/anti-interrupt
```

Skopiuj też `scripts/` i `docker-compose.yaml`, jeśli klaster ma stać na maszynie z laboratorium.

**Klaster.** Dwie możliwości:

- **3 węzły `docker compose` na jednej maszynie** (jak na laptopie). Przed startem podnieś heap w
  `docker-compose.yaml` (`MAX_HEAP_SIZE: 1G`, `HEAP_NEWSIZE: 200M`): przy 128 MB Cassandra dostała
  OOM przy dużych paczkach. Klienci z innych maszyn łączą się z `<ip-maszyny>:9042`.
- **Cassandra na kilku maszynach.** Każdy węzeł z tym samym `cluster_name`, wspólnym seedem i RF = 3.
  Klientom wystarczy adres jednego węzła (`--nodes host:9042`); resztę sterownik znajdzie sam.
  Skrypty awarii (`failure-demo.sh`) zakładają kontenery `cass1..3`; na prawdziwych maszynach awarię
  robi się ręcznie (`systemctl stop cassandra` / `nodetool drain`), a moment zapisuje się w notatce.

**Zegary.** `--start-at` wymaga zsynchronizowanych zegarów: na każdej maszynie
`timedatectl` powinien pokazać `System clock synchronized: yes`.

## 2. Runbook

```sh
# 0. klaster (wariant compose)
docker compose up -d --wait                  # ok. 3–4 min; zwraca się, gdy wszystkie węzły są zdrowe
docker exec cass1 nodetool status            # 3 × UN

# 1. schemat (raz, z dowolnej maszyny)
CASS=10.0.0.5:9042                           # adres jednego węzła
./anti-interrupt migrate --nodes $CASS
#    świeży start: ./anti-interrupt migrate --nodes $CASS --clean   (usuwa i zakłada wszystkie tabele)

# 2. run na kilku maszynach: te same RUN i START wszędzie, inny --client-id na każdej
RUN=$(uuidgen)
START=$(date -u -d '+1 minute' +%Y-%m-%dT%H:%M:%SZ)
echo "RUN=$RUN START=$START"                 # przekaż pozostałym maszynom

./anti-interrupt agent --nodes $CASS --run-id $RUN --start-at $START --client-id lab-01 \
    --rooms 4 --users-per-room 10 --freq 100 --duration 60 --mode races
#    na maszynie 2: --client-id lab-02, na maszynie 3: --client-id lab-03

# 3. zebranie wyników na jednej maszynie i audyt (zaraz po runie)
scp -r lab-02:anti-interrupt/runs/$RUN/lab-02 runs/$RUN/
scp -r lab-03:anti-interrupt/runs/$RUN/lab-03 runs/$RUN/
./anti-interrupt audit --nodes $CASS --run-dir runs/$RUN      # kod 0 = wszystkie wyrocznie OK
./anti-interrupt table runs/$RUN                              # jeden wiersz podsumowania

# 4. awarie (wariant compose, na maszynie z klastrem)
make fault-one ; make fault-two ; make fault-netem            # wyniki w runs/<run_id>/

# 5. stress test (jeden klient) albo ta sama macierz na 3 maszynach
make stress                                                   # runs/stress-<czas>.md i .csv
```

Na kilku maszynach stress test robi się wierszami: dla każdego `--users-per-room` nowy `RUN` i
`START`, wszyscy klienci startują razem, po każdym wierszu `audit --run-dir`, na koniec
`./anti-interrupt table runs/<id1> runs/<id2> ... --csv wyniki.csv`.

**Pułapki.**
- Audit rób zaraz po runie. Telemetria wygasa po 10 minutach i zostawia tombstony; po dużym stress
  teście skan kolejnych runów może przekroczyć limit 100 000 tombstonów i skończyć się wynikiem
  `inconclusive`. Wtedy `migrate --clean` przed następnym pomiarem.
- `--start-at` z przeszłości (ponad 1 s) jest odrzucany: podaj czas z zapasem.
- Każdy klient jednego runu musi mieć inny `--client-id` (domyślnie hostname, więc dwa klienty na
  jednej maszynie trzeba nazwać ręcznie); `audit` odrzuci dwa summary od tego samego klienta.
- Kontakt `--nodes` to jeden adres; wszystkie węzły muszą słuchać na tym samym porcie.

## 3. Scenariusz pokazu (ok. 12 minut)

Przygotuj przed zajęciami: działający klaster, wykonany `migrate`, plik `runs/stress-*.md` z
pomiarem i jeden run two-down (`make fault-two` trwa ok. 2,5 min, więc lepiej pokazać gotowe
artefakty i ewentualnie uruchomić na żywo w tle).

| # | Co robimy | Komenda | Czego się spodziewać | Czas |
|---|---|---|---|---|
| 1 | Klaster i schemat | `docker exec cass1 nodetool status`; `make connect` → `DESCRIBE TABLES;` | 3 × UN, 9 tabel; omówić klucze `audio_telemetry` i `floor_claims` (REPORT §3) | 2 min |
| 2 | Rywalizacja o głos z 3 maszyn | runbook krok 2 z `--duration 30 --mode races` na 3 maszynach | w logach klientów `Run starting` w tej samej sekundzie | 1 min |
| 3 | Audyt | `./anti-interrupt audit --run-dir runs/$RUN` | `ok: true`, `multiple_winners: 0`, `contenders_histogram` z turami po kilka–kilkanaście osób z różnych klientów, `verdict: no_loss` | 2 min |
| 4 | Podgląd tury w bazie | w `cqlsh`: `SELECT turn_seq, priority_tier, claim_ts, user_id, claim_status FROM floor_claims WHERE room_id='<tag>-room-000' LIMIT 12;` | jedna tura: pierwszy wiersz `SPEAKING`/`RELEASED`, reszta `QUEUED`; brak LWT i `DELETE` | 2 min |
| 5 | Rozjechane zegary | `./anti-interrupt agent --nodes $CASS --mode skew --duration 20` | `multi_winner_turns: 0`, `turn_seq` rośnie, 0 błędów mimo ±60 s | 1 min |
| 6 | Awaria 2 z 3 węzłów | gotowy `runs/<id>/` z `make fault-two` (`faults.ndjson`, `summary.json`, `audit-early.json`, `audit.json`) | claimy `unavailable`/`timeout` w czasie awarii, klient nie wisi; `audit-early` = `loss`, `audit` po hintach = `no_loss` | 2 min |
| 7 | Stress test | `cat runs/stress-*.md` | potwierdzone ramki/s przestają rosnąć przy 4–5 tys./s, odrzucenia policzone, audit OK | 1 min |
| 8 | Ograniczenia | REPORT §7 i §8 | A4/A5/A6 bez pisarzy; jeden host vs laboratorium | 1 min |

Pytania, na które warto mieć odpowiedź: dlaczego nie LWT (koszt Paxosa, wymóg projektu); co jeśli
dwóch kandydatów ma ten sam `claim_ts` (rozstrzyga `user_id`, tryb `collision`); dlaczego telemetria
przy ONE (przepustowość, a audit i hinty pokazują koszt); co ogranicza przepustowość (writer klienta i
heap, REPORT §4 A1).
