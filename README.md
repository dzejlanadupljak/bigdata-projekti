# Sistemi za obradu i analizu velikih podataka – projekti 1, 2 i 3 (2025/26)

| Projekat | Tema | Tehnologije |
|---|---|---|
| **P1 – Big Data Storage & Processing** | **Piraeus AIS Dataset** (lista #10) – kretanje brodova u Saronskom zalivu oko luke Pirej | HDFS, Apache Spark (PySpark) batch, pandas, Docker |
| **P2 – Big Mobility Data Stream Analytics** | SUMO simulacija saobraćaja za grad **Graz (Austrija)** | SUMO, Kafka, Spark Structured Streaming, Apache Flink (PyFlink), Folium |
| **P3 – Big Data Analytics** | Isti AIS skup kao u P1 – klasifikacija tipa broda i predikcija brzine | Spark MLlib (Random Forest, GBT), HDFS, Matplotlib/Seaborn/Plotly |

> **Zašto Piraeus AIS?** Podaci su prostorno-vremenski (lat/lon + vreme), pa prirodno podržavaju filtere „po lokaciji/oblasti i vremenu“ koje traže P1 i P3. Za ML postoje dva smislena zadatka: tip broda iz kinematike i brzina u sledećem AIS izveštaju.
>
> **Pravi podaci koji se koriste:** `unipi_ais_dynamic_jul2018.csv` (1,7 GB, 13,7 M zapisa), ceo **jul 2018** → `data/ais/piraeus_ais.csv` = **7.981.830 zapisa, 1,21 GB**, sortirano po vremenu. Bitne osobine pravih podataka (dobre za prezentaciju):
> - **42% zapisa su duplikati** (isti brod, isti trenutak – isti AIS izveštaj primljen više puta, najviše u lukama). `prepare_data.py` ih izbacuje (5,75 M od 13,7 M). Bez toga bi P1 brojao iste zapise dvaput, a u P3 bi `Δt = 0` pokvario izvedene atribute (ubrzanje, promena kursa);
> - fajl **nije sortiran po vremenu**, pa se period bira filterom `--start/--end`, a ne „prvih 1 GB“;
> - **rupe u podacima:** nema zapisa za 5–8. i 16–22. jul;
> - 46% zapisa nema `heading`, a 9% nema `course` (u P3 se popunjavaju, ne izbacuju);
> - pokrivenost prijemnika je otprilike lat 37,66–38,04 i lon 23,27–23,73 (Poros i Agioi Theodoroi su van nje);
> - tipovi: Passenger 1,31 M zapisa, Tanker 1,09 M, Pleasure 0,99 M, Tug 0,76 M, Cargo 0,54 M, High-speed 0,45 M; Unknown/Other ~1 M (izbacuju se u P3).

---

## Struktura repozitorijuma

```
docker/            docker-compose (HDFS, Spark, Kafka, Flink), Dockerfile-ovi, submit.sh
common/            ais_common.py (šema, filteri, izvedeni atributi), saronic_areas.csv (imenovane oblasti)
p1/                prepare_data.py, spark_analysis.py, standalone_analysis.py, benchmark.sh, hdfs_upload.sh
p2/sumo/           build_scenario.sh (Graz), sumo_to_csv.py, extract_edges.py, fetch_entities.py
p2/                producer.py, spark_streaming.py, flink_streaming.py, results_consumer.py,
                   flink_metrics.py, analyze_performance.py, create_topics.sh
p3/                prepare_features.py, train.py, predict.py, visualize.py, benchmark.sh
tools/             plot_benchmark.py, make_synthetic_ais.py, make_synthetic_sumo.py (brzi testovi)
data/  results/    ulazni podaci i rezultati (nisu u git-u)
```

## 0. Priprema okruženja

Potrebno: Docker Desktop (8+ GB RAM dodeljeno Docker-u), Python 3.10+, za P2 i [SUMO](https://sumo.dlr.de/docs/Downloads.php).

```bash
cd docker
docker compose build                                  # bigdata-spark i bigdata-pyflink slike
docker compose up -d namenode datanode spark-master spark-worker-1 spark-worker-2
```
Web UI: HDFS http://localhost:9870 · Spark http://localhost:8080 · Flink http://localhost:8081

Sve aplikacije se pokreću iz **posebnog kontejnera `client`** koji je povezan sa klasterom u zajedničku mrežu `bigdata` (to traži zadatak):
```bash
docker compose run --rm client bash         # otvara shell u /workspace (= root repozitorijuma)
./docker/submit.sh <skripta.py> [argumenti] # spark-submit na spark://spark-master:7077
```
`SPARK_MASTER="local[*]" ./docker/submit.sh ...` pokreće istu aplikaciju lokalno, za poređenje.

> Na Apple Silicon Mac-u: ako `apache/hadoop:3.3.6` ne radi, dodaj `platform: linux/amd64` za namenode i datanode.
> `docker compose down` briše HDFS podatke, pa između sesija koristi `docker compose stop`.

**Brzi test bez pravih podataka** (proverava ceo lanac za par minuta):
```bash
python tools/make_synthetic_ais.py --vessels 250 --days 14 --out-dir data/raw_test
python p1/prepare_data.py --dynamic data/raw_test/unipi_ais_dynamic_test.csv \
       --static data/raw_test/unipi_ais_static.csv --out data/ais/piraeus_ais.csv --target-gb 0.1 --augment
```

---

## Projekat 1 – Big Data Storage & Processing (30 poena)

### 1.1 Podaci
1. Sa https://zenodo.org/records/6323416 preuzmi `unipi_ais_dynamic_2018.zip` (~1.7 GB) i `ais_static.zip` i raspakuj ih u `data/raw/`.
2. Pripremi ~1 GB CSV. Skripta spaja dinamičke i statičke podatke, dodaje kategoriju broda i čitljiv timestamp, a na kraju izbacuje duplikate `(vessel_id, t)` i sortira po vremenu (`--keep-duplicates` to isključuje). Dopuna (`--augment`) **nije potrebna** jer pravih podataka ima dovoljno:
```bash
cd data/raw && unzip unipi_ais_dynamic_2018.zip unipi_ais_dynamic_jul2018.csv -d unipi_ais_dynamic_2018 && unzip ais_static.zip && cd ../..
python p1/prepare_data.py --dynamic data/raw/unipi_ais_dynamic_2018/unipi_ais_dynamic_jul2018.csv \
       --static data/raw/ais_static/unipi_ais_static.csv --start 2018-07-01 --end 2018-08-01 --target-gb 100
bash p1/hdfs_upload.sh        # -> hdfs:///ais/raw/piraeus_ais.csv
```
Skripta sama prepoznaje nazive kolona (`t`/`timestamp`, `vessel_id`, `lon`, `lat`, `heading`, `course`, `speed`, `shiptype`). Ako se nazivi fajlova razlikuju, samo promeni putanju.

### 1.2 Spark aplikacija – `p1/spark_analysis.py`
Sve tri komande primaju iste filtere kao argumente: `--start/--end`, `--hours 7-9`, `--days`, `--vessel-type`, `--vessel-id`, `--country`, `--area`, `--bbox w,s,e,n`, `--min/max-speed`, `--moving Y|N`.

| komanda | šta radi | primer |
|---|---|---|
| `filter` | filtriranje, sortiranje i prikaz atributa | najbrži putnički brodovi u luci Pirej 1–7. jula, 7–9h |
| `count` | broj **različitih brodova** i broj zapisa po atributu (analogno „broju vozila na raskrsnici“) | broj brodova po oblasti i tipu u jednom danu |
| `stats` | min, max, avg, std (+ `--percentiles` za medijanu i kvartile) atributa grupisano po zadatom atributu | brzina po tipu broda i satu |

```bash
./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \
   filter --area "Piraeus - centralna luka" --vessel-type Passenger --start 2018-07-01 --end 2018-07-08 \
          --hours 7-9 --sort-by speed --desc --limit 20

./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \
   count --group-by area,vessel_type --start 2018-07-10 --end 2018-07-11

./docker/submit.sh p1/spark_analysis.py --input hdfs://namenode:8020/ais/raw \
   --output hdfs://namenode:8020/results/p1/stats_type_hour \
   stats --group-by vessel_type,hour --metrics speed_kmh,course --moving Y --percentiles
```
Izvedeni atributi: `date`, `hour`, `day_of_week`, `speed_kmh`, `is_moving`, `cell` (mreža 0.05°) i `area`. Oblast `area` je imenovana luka, marina ili sidrište iz `common/saronic_areas.csv`; tačka se pridružuje oblasti po haversine rastojanju. Centri oblasti su provereni na pravim podacima (mesta gde je najviše brodova koji miruju).

### 1.3 Samostalna Python aplikacija – `p1/standalone_analysis.py`
Ima iste komande i argumente, ali radi u pandas-u. Fajl se čita u delovima, a statistike se računaju inkrementalno (n, Σx, Σx², min, max).

### 1.4 Testiranje performansi
```bash
bash p1/benchmark.sh                 # REPEAT=3; WITH_3W=1 za i 3 workera
python tools/plot_benchmark.py results/p1_timings.csv
```
Porede se: samostalni Python, Spark `local[1]`, `local[*]`, klaster sa 1 i 2 (3) workera. Svaka aplikacija se pokreće kao poseban kontejner u mreži klastera. Rezultat su grafici `p1_timings.png` (vremena) i `p1_timings_speedup.png` (ubrzanje).

> Na lokalnom testu sa 1 M zapisa pandas je bio brži od Spark-a (~4 s naspram ~13 s), jer Spark ima fiksni trošak pokretanja. Na 1 GB i klasteru odnos se menja. Upravo to je dobra tema za prezentaciju.

---

## Projekat 2 – Big Mobility Data Stream Analytics (30 poena)

**Grad: Graz, Austrija** (bbox `15.400,47.045,15.480,47.095`). Ako je i on zauzet, promeni `BBOX` u `p2/sumo/build_scenario.sh`.

### 2.1 SUMO podaci (~1 GB, Emission + FCD output)
Najlakše je SUMO pokrenuti u zvaničnom Docker kontejneru. Na Intel Mac-u `pip install eclipse-sumo` traži Homebrew `gdal`, a `netconvert` se bez njega ne pokreće:
```bash
docker run --rm -v "$PWD":/workspace -w /workspace -e END=7200 -e PERIOD=0.5 \
       ghcr.io/eclipse-sumo/sumo:latest bash p2/sumo/build_scenario.sh
# ili lokalno: export SUMO_HOME=...; END=7200 PERIOD=0.5 bash p2/sumo/build_scenario.sh
#   osmGet -> netconvert -> randomTrips (putnička vozila, kamioni, autobusi) -> sumo (fcd + emission)
#   + data/sumo/edges.csv (ulice sa imenima i koordinatama) + data/sumo/entities.csv (OSM objekti)
python p2/sumo/sumo_to_csv.py --fcd p2/sumo/output/fcd.xml --emission p2/sumo/output/emission.xml \
       --out data/sumo/graz_mobility.csv --max-gb 1.0
```
OSM mapa: skripta prvo pokušava Overpass (`osmGet.py`, pa `curl`). Ako je Overpass preopterećen (HTTP 406/502/504, što se često dešava), preuzima gotov izvod `Graz.osm.gz` sa BBBike-a i seče ga na bbox skriptom `p2/sumo/crop_osm.py`. Na isti način `fetch_entities.py --osm-file` čita entitete iz lokalnog OSM fajla.
Veličinu podešavaš sa `END` (trajanje) i `PERIOD` (gustina saobraćaja). Ako je CSV manji od 1 GB, povećaj `END` ili smanji `PERIOD`.
Alternativa preko GUI-ja: `python $SUMO_HOME/tools/osmWebWizard.py` → Graz, pa u `.sumocfg` uključi `fcd-output` (sa `fcd-output.geo=true`) i `emission-output`.

**Prostorni entiteti** (`fetch_entities.py`, Overpass API): bolnice, univerziteti, škole, parkovi, trgovi, crkve, tržni centri, muzeji... Svaki ima ime, kategoriju i lat/lon. Fajl `data/sumo/entities.csv` možeš ručno skratiti na 10–20 najzanimljivijih objekata, npr. Hauptplatz, Schlossberg, LKH-Universitätsklinikum, Murpark, TU Graz.

### 2.2 Kafka + producer (slog po slog)
```bash
cd docker && docker compose up -d kafka spark-master spark-worker-1 spark-worker-2 jobmanager taskmanager
bash ../p2/create_topics.sh
docker compose run --rm client python3 p2/producer.py --input data/sumo/graz_mobility.csv --speedup 20
#   --speedup N : N simuliranih sekundi u 1 realnoj   |   --rate 5000 : fiksno 5000 poruka/s
```

### 2.3 Spark Structured Streaming – `p2/spark_streaming.py`
```bash
docker compose run --rm client bash -c 'PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  ./docker/submit.sh p2/spark_streaming.py --window-type sliding --window 60 --slide 20 \
  --attributes CO2,NOx,PMx,noise --radius 200'
```
### 2.4 Apache Flink – `p2/flink_streaming.py` (PyFlink, ista logika)
```bash
docker exec jobmanager flink run -d -py /workspace/p2/flink_streaming.py \
  --window-type sliding --window 60 --slide 20 --attributes CO2,NOx,PMx,noise --radius 200
```
Ulazni argumenti obe aplikacije: tip prozora (`tumbling`/`sliding`), dužina i pomeraj prozora, atributi zagađenja, radijus oko entiteta i watermark.

Spark radi u `--output-mode append` (podrazumevano): rezultat prozora se šalje **jednom**, kada watermark pređe kraj prozora, isto kao kod Flink-a. Samo tako je poređenje kašnjenja fer. (`update` šalje delimične rezultate na svakih 5 s i Spark tada izgleda nerealno brz.)
Checkpoint je na deljenom folderu `/workspace/checkpoints/p2-spark/<label>-<vreme>` (vidi ga driver i svi workeri), novi za svako pokretanje. Folder `checkpoints/` povremeno obriši.
Obe aplikacije u event-time prozorima računaju:
- **(a)** zagađenje oko svakog entiteta (CO2, CO, HC, NOx, PMx, noise: prosek, max, suma) i broj vozila u blizini;
- **(b)** ulice sa najviše saobraćaja (broj različitih vozila po ulici, prosečna brzina);
- **(c)** rezultate šalju kao JSON na topic `traffic-results`.

### 2.5 Consumer + mapa (Folium)
```bash
docker compose run --rm client python3 p2/results_consumer.py --label rate5000
#   -> results/p2_map.html (krugovi = zagađenje oko entiteta, tačke = saobraćaj po ulicama)
#   -> results/p2_results_{spark,flink}.jsonl, results/p2_latency_{spark,flink}.csv
```

### 2.6 Poređenje performansi Spark vs Flink
Za svaku ulaznu brzinu (npr. `--rate 2000`, `5000`, `10000`, pa `--rate 0` = maksimum):
1. pokreni **jedan** engine (Spark **ili** Flink) i consumer sa `--label rateN`;
2. za Flink dodatno: `docker compose run --rm client python3 p2/flink_metrics.py --label rateN`;
3. pusti producer oko 3–5 min, pa zaustavi job (`flink cancel <id>` ili Ctrl+C za Spark).

Na kraju pokreni `python p2/analyze_performance.py`. Rezultat je `results/p2_performance.png`: end-to-end kašnjenje (p50/p95/p99) i propusnost oba engine-a. Isti eksperiment možeš ponoviti sa tumbling i sliding prozorima, kao i sa 1 i 2 taskmanager-a (`FLINK_TASKMANAGERS=1`), odnosno 1 i 2 Spark workera.

**Lokalni test bez Kafke** (sintetički podaci): `python tools/make_synthetic_sumo.py`, zatim
`python p2/sumo/sumo_to_csv.py --fcd data/sumo_test/fcd.xml --emission data/sumo_test/emission.xml --out data/sumo_test/mobility.csv`,
`python p2/producer.py --input data/sumo_test/mobility.csv --to-dir data/sumo_test/json`, a onda
`spark_streaming.py --source files --sink console ...` ili `flink_streaming.py --source files --sink print ...`.

---

## Projekat 3 – Big Data Analytics (40 poena)

### 3.1 Feature-i i podela podataka – `p3/prepare_features.py`
Za svaki AIS zapis se, prozorskim funkcijama po brodu, računaju: Δt i pređeni put od prethodnog zapisa, ubrzanje, promena kursa, pokretni prosek/std/max brzine (5–10 zapisa), vijugavost putanje, kao i sat, dan, oblast i lat/lon.
Podaci se dele **po vremenu**: pre `--split-date` je TRAIN, a ostalo je **OSTATAK**, koji se ne koristi za treniranje. Oba dela se čuvaju kao Parquet na HDFS-u. Podrazumevano `--split-date auto` uzima prvi dan posle 75% **zapisa** (celi dani; po vremenskom opsegu bi zbog rupa u podacima train imao samo ~55% zapisa). Za jul 2018 to je **27. jul**: train = 1–26. jul, ostatak = 27–30. jul (petak–ponedeljak, pa ima i radnih dana i vikenda).
```bash
./docker/submit.sh p3/prepare_features.py --input hdfs://namenode:8020/ais/raw
```
### 3.2 Treniranje, validacija i testiranje – `p3/train.py`
| zadatak | labela | RF | GBT |
|---|---|---|---|
| klasifikacija | `vessel_type` (Passenger, Cargo, Tanker, Fishing, High-speed craft, Pleasure, Tug) | `RandomForestClassifier` | `OneVsRest(GBTClassifier)` – GBT je u MLlib-u samo binarni |
| regresija | `speed_next` – brzina u sledećem AIS izveštaju (≤10 min) | `RandomForestRegressor` | `GBTRegressor` |

Podaci se dele na 70% trening, 15% validacija i 15% test **po brodu** (`vessel_id`), ne po zapisu: svi zapisi jednog broda su samo u jednom skupu. Inače bi model „prepoznavao“ isti brod i tačnost bi bila lažno visoka. Hiperparametri (`ParamGrid`: broj stabala, dubina, broj iteracija) se biraju na validacionim brodovima, a konačna ocena je na test brodovima.
Uz svaki model se računa i **baseline**: najčešća klasa (klasifikacija) i „brzina ostaje ista“ (regresija). RF/GBT imaju smisla samo ako su bolji od baseline-a, pa to prikaži i na prezentaciji.
Kod regresije je baseline vrlo jak (RMSE ≈ 0,20 čvora, jer je sledeći izveštaj obično za nekoliko sekundi). Prva verzija, koja je direktno predviđala `speed_next`, bila je **lošija** od baseline-a (RF 0,50, GBT 0,54). Zato modeli uče **promenu brzine** `speed_next − speed`, a predikcija je `speed + promena` (rezidualno učenje, dva `SQLTransformer`-a u pipeline-u). Tako su oba modela bolja od baseline-a: RF 0,181, GBT 0,184. Najvažniji feature je ubrzanje (`accel`). Najbolji **PipelineModel** (indekseri + assembler + model) čuva se na HDFS-u u MLlib formatu: `hdfs:///models/ais/<task>/<rf|gbt>`.
```bash
./docker/submit.sh p3/train.py --task classification --algo rf,gbt --sample 0.3
./docker/submit.sh p3/train.py --task regression     --algo rf,gbt --sample 0.3
```
Metrike, najbolji parametri, vreme treniranja i važnost feature-a se upisuju u `results/p3_metrics.json`.

### 3.3 Primena modela na ostatku podataka – `p3/predict.py`
Model se primenjuje na ostatak podataka sa **različitim prostorno-vremenskim parametrima**:
```bash
# ostatak podataka = 27–30. jul 2018 (petak, subota, nedelja, ponedeljak)
./docker/submit.sh p3/predict.py --task classification --algo rf,gbt --run-name all
./docker/submit.sh p3/predict.py --task classification --algo rf,gbt --area "Piraeus - centralna luka" --hours 6-10 --run-name pirej_jutro
./docker/submit.sh p3/predict.py --task classification --algo rf,gbt --area "Flisvos marina (Faliro),Alimos marina,Glyfada - marina" --run-name marine
./docker/submit.sh p3/predict.py --task classification --algo rf,gbt --bbox 23.50,38.00,23.60,38.05 --hours 0-6 --run-name elefsina_noc
./docker/submit.sh p3/predict.py --task regression --algo rf,gbt --run-name all
./docker/submit.sh p3/predict.py --task regression --algo rf,gbt --start 2018-07-28 --end 2018-07-30 --moving Y --run-name vikend_u_pokretu
```
Rezultati u CSV i JSON formatu idu u `results/p3/` (uzorak predikcija, tačnost/greška po oblasti i satu, matrica konfuzije), a kompletne predikcije u `hdfs:///results/p3/`.

### 3.4 Vizuelizacija – `p3/visualize.py`
```bash
python p3/visualize.py --run-name all          # (i za druge scenarije: --run-name pirej_jutro ...)
```
Pravi sledeće grafike: RF vs GBT po scenarijima, matrice konfuzije, tačnost po oblasti i satu, stvarna vs predviđena brzina, raspodelu greške, MAE po tipu broda, važnost feature-a, kao i interaktivne Plotly mape (tačne i pogrešne predikcije na mapi).

### 3.5 Performanse
```bash
SAMPLE=0.1 bash p3/benchmark.sh && python tools/plot_benchmark.py results/p3_bench_timings.csv
```

---

## Prezentacije (predlog slajdova)
- **P1:** skup podataka i preprocesiranje → arhitektura (HDFS + Spark klaster u Docker-u, client kontejner) → funkcionalnosti i primeri upita sa rezultatima → poređenje performansi (grafik + ubrzanje) → zaključak.
- **P2:** SUMO scenario za Graz (mapa mreže, broj vozila, veličina podataka) → izbor entiteta → arhitektura (SUMO → CSV → producer → Kafka → Spark/Flink → Kafka → consumer/Folium) → prozori i upiti → snimak mape → Spark vs Flink (kašnjenje, propusnost) → zaključak.
- **P3:** feature engineering → podela train/ostatak → modeli i ParamGrid → metrike RF vs GBT → predikcije po scenarijima (mape, matrice konfuzije) → performanse na klasteru → zaključak.

## GitHub
```bash
git init && git add . && git commit -m "Big Data projekti 1-3" && git branch -M main
git remote add origin git@github.com:lamijanicevic/bigdata-projekti.git && git push -u origin main
```
