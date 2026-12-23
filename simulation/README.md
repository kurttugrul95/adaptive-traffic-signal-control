# simulation
SUMO simulasyonu, harita, senaryolar, TraCI veri okuma ve karar servisi bu klasorde bulunur.

## Harita (`map/`)

Bolge: Kocaeli / Izmit, Milli Irade Meydani cevresi (yaklasik 570 m x 1100 m).
Sinir kutusu (enlem/boylam): 40.7595 - 40.7695 K, 29.9380 - 29.9445 D.

Harita verisi: © OpenStreetMap contributors (ODbL, <https://www.openstreetmap.org/copyright>).

| Dosya | Anlami |
|---|---|
| `izmit_overpass.txt` | Overpass sorgusu (kutudaki butun `highway` yollari ve kutu icindeki dugumleri) |
| `izmit_raw.osm` | Ham OSM verisi (Overpass'tan, 19 Aralik 2026'da indirildi, yaklasik 0,2 MB) |
| `izmit_joins.nod.xml` | OSM'de kol kol ayri etiketli iki kavsagin elle birlestirilmesi |
| `izmit.netccfg` | `netconvert` ayarlari |
| `izmit.net.xml` | Uretilen SUMO yol agi (SUMO 1.28.0) |

### Haritayi yeniden uretmek

Ham veri Git'te durur, internet gerekmez. Yalnizca agi yeniden uretmek icin:

```
cd simulation/map
netconvert -c izmit.netccfg
```

Ham veriyi de bastan indirmek icin (yeni indirilen veri OSM'deki guncel haliyle gelir, ag degisebilir):

```
cd simulation/map
curl -s -A "traffic-signal-course-project" --data-urlencode "data@izmit_overpass.txt" https://overpass-api.de/api/interpreter -o izmit_raw.osm
```

### Yapilan secimler

- Yalnizca otomobil yollari alinir (`keep-edges.by-vclass=passenger`): tramvay, bisiklet ve yaya yollari elenir.
- Overpass sorgusu dugumleri kutuyla kirpar. Kirpmayi `netconvert` yapinca kutudan tasan uzun yollar agi 3,4 km'ye kadar buyutuyordu.
- OSM'de her kol ayri `traffic_signals` dugumu olarak etiketli oldugundan `netconvert` iki gercek kavsagi
  (merkez ve kuzey) parcalara bolup her koluna ayri isik veriyordu. Bunlar `izmit_joins.nod.xml` ile birlestirildi.
- Harita sinirinda kalan tek kollu sahte isik (dugum `9650156363`) kaldirildi (`tls.unset`).
- Merkez ve kuzey kavsaklarin icindeki isiksiz ara dugumler de ayni kavsaga katildi. Disarida kaldiklarinda
  araclar kavsak icinde kilitleniyordu (her 2 sn'de bir arac talebinde araclarin yaklasik %14'u isinlaniyordu).
- Sabit sureli temel plan `map/fixed_plan.add.xml`: SUMO `tlsCycleAdaptation.py` (Webster yontemi) ile
  normal senaryonun talebinden hesaplanir. `netconvert`'in varsayilan 90 sn planina gore normal talepte
  bekleme suresi yaklasik yariya indi, boylece adaptif sistem zayif degil makul bir plana karsi karsilastirilir.

### Isikli kavsaklar

Agda 7 isik programi var. Yerel koordinatlar (x, y) metredir, sol alt kose (0, 0).

| # | Konum (x, y) | Gelen kenar / serit | Faz | Not |
|---|---|---|---|---|
| 1 | 221, 221 | 3 / 3 | 4 | guney |
| 2 | 168, 326 | 6 / 10 | 12 | |
| 3 | 414, 347 | 4 / 7 | 8 | #2'ye 200-227 m |
| 4 | 49, 602 | 2 / 3 | 4 | bati |
| 5 | 239, 655 | 11 / 21 | 12 | **merkez**, Gazanfer Bilge Blv. x Cumhuriyet/Ataturk (Milli Irade Meydani cevresi) |
| 6 | 362, 661 | 3 / 5 | 6 | Ataturk Blv. / Gelibolu Sk. / Sehit Rafet Karacan Blv., #5'e 53-69 m |
| 7 | 192, 985 | 12 / 22 | 12 | kuzey, Gazanfer Bilge Blv. x Turan Gunes Cd., #5'e yaklasik 280 m |

Olculen ve yonetilecek uc kavsak (`config.toml` icindeki `[intersections]`): `junction_1` = #5 (merkez),
`junction_2` = #6, `junction_3` = #7. Uzun SUMO kimlikleri yerine mesajlarda bu kisa adlar kullanilir.
Kavsak, serit ve plan adlari `contracts/messages.md` bolum 8'e ayri bir PR ile bildirilecek.

Bilinen kisit: kirpilmis agin uclarinda bazi yonler baglanmiyor. Rota uretirken `--validate` ile gecersiz rotalar elenir.

## Kurulum

SUMO 1.28.0 ve Python 3.12 gerekir. Depo kokunden:

```
python -m venv simulation/.venv
simulation/.venv/Scripts/python -m pip install -r simulation/requirements.txt
```

Linux'ta `Scripts` yerine `bin` yazilir.

## Senaryolar

| Senaryo | Talep (1800 sn) | Arac |
|---|---|---|
| `normal` | her 3 sn'de bir arac | 600 |
| `yogun_1` | her 2 sn'de bir arac | 900 |
| `yogun_2` | normal + 600-1200 sn arasinda iki yonden ani yigilma | 775 |

Rota dosyalari Git'te durur; sabit ve adaptif kosular ayni dosyayi kullanir. Yeniden uretmek icin
(rota dosyalari ve sabit plan degisir):

```
simulation/.venv/Scripts/python simulation/scenarios/generate.py
```

## Kosu ve olcum ureticisi

```
simulation/.venv/Scripts/python simulation/run_sim.py --scenario normal --repeat 1 --sink file
```

- `--sink kafka` (varsayilan) mesajlari `config.toml`'daki topic'e yazar. Adres `KAFKA_BOOTSTRAP` ile degistirilebilir.
- `--sink file` Kafka gerektirmez, `output/<run_id>/measurements.jsonl` dosyasina yazar.
- `tripinfo.xml` ve `statistics.xml` ayni klasore yazilir.
- `--repeat` ayni zamanda SUMO tohumudur.
- Gelen seritlerin bazilari cok kisa oldugu icin her serit olcumu yukari yonde en az 60 m'ye uzatilir;
  `lane_id` kavsaga giren seridin adidir.

### Sabit planla ilk olcumler (tohum 1)

| Senaryo | `junction_1` ort. kuyruk | `junction_2` | `junction_3` | Isinlanma |
|---|---|---|---|---|
| `normal` | 11,9 | 1,1 | 1,1 | 2 |
| `yogun_1` | 38,6 | 13,1 | 3,1 | 25 |
| `yogun_2` | 42,0 | 15,8 | 6,2 | 2 |

## Karar servisi (adaptif mod)

```
simulation/.venv/Scripts/python simulation/run_sim.py --scenario yogun_1 --mode adaptive --sink file
```

Dosyalar: `controller.py` (karar mantigi, SUMO'dan bagimsiz), `decision_service.py` (karari TraCI ile uygular,
Mesaj 3 uretir), `indicators.py` (gostergeler).

- Her kavsak icin her 30 sn'lik gosterge penceresinde bir karar (`keep` / `switch`) uretilir.
- `avg_queue_length >= high_on` olan 3 ardisik pencere -> `plan_high`.
- `plan_high` iken `avg_queue_length < high_off` olan 3 ardisik pencere -> `plan_default` (histerezis).
- Iki degisiklik arasinda en az 120 sn gecer (minimum kontrol araligi).
- Sinyal aniden atlamasin diye degisiklik, mevcut dongu basa dondugunde uygulanir.
- `plan_high`: `map/high_plan.add.xml`, `yogun_1` talebinden Webster yontemiyle hesaplanir.

| Kavsak | high_on | high_off | low_below |
|---|---|---|---|
| `junction_1` | 18 | 10 | 6 |
| `junction_2` | 8 | 4 | 2 |
| `junction_3` | 8 | 4 | 2 |

Esikler yalnizca ayar tohumlari **101-103** ile secildi; raporlanan kosular **1-3** tohumlarini kullanir.

Karar servisi, TraCI baglantisi tek oldugu icin kosucunun surecinde calisir.

`--sink file` modunda gostergeler Spark yerine `indicators.py` icindeki yerel hesapla (sozlesmedeki tanimlarla)
uretilir. `--sink kafka` modunda `traffic.indicators` topic'inden okunur ve kararlar `traffic.decisions`
topic'ine yazilir.

## Gercek veri platformuyla calisma (Kafka + Spark + ClickHouse)

Platform `data-platform/` klasorundedir (Developer B). Baslatmak icin o klasorun README'sine bakin; ozet:

```
cd data-platform
cp .env.example .env          # CHANGE_ME parolalarini degistirin
docker compose --env-file .env --env-file config/platform.env up -d
```

Sonra, depo kokunden bir kosu (`--sink kafka` varsayilandir):

```
simulation/.venv/Scripts/python simulation/run_sim.py --scenario yogun_1 --mode adaptive --repeat 1
```

Adaptif modda kosucu her 30 sn'lik pencere sinirinda, bir onceki pencerenin uc kavsak gostergesi
`traffic.indicators`'tan gelene kadar (en fazla `indicator_wait_s`) simulasyonu bekletir. Boylece karar,
gostergenin varis zamanina degil simulasyon saatine baglidir ve kosular tekrarlanabilir. Spark gecikmesi
simulasyonun duraklama suresini belirler (asagidaki olcumlere bakin).

**Onemli: bir platform ayaginda tek kosu.** Spark isi tek bir kuresel watermark kullanir. Bir kosu simulasyon
saatini 1800'e tasiyinca, sonraki kosunun (saat yeniden 0'dan baslar) olcumleri "gec veri" sayilip atilir ve
hic gosterge uretilmez. Bu nedenle birden fazla kosu icin her kosudan once Kafka topic'leri ve Spark
kapsayicisi sifirlanmalidir; `kafka_experiments.py` bunu otomatik yapar (ClickHouse verisi korunur,
`data-platform/spark/indicators_job.py` degistirilmez):

```
simulation/.venv/Scripts/python simulation/kafka_experiments.py --compose-dir data-platform
```

Bu betik 18 kosuyu sirayla yapar, kosu basina yaklasik 1,5 (sabit) ve 12 (adaptif) dakika surer.
Sonra gecikme ve islenen kayit/saniye, B'nin ClickHouse tablolarindan okunur:

```
CLICKHOUSE_PASSWORD=... simulation/.venv/Scripts/python simulation/pipeline_metrics.py
```

Spark gostergelerinin dogrulugu: ayni olcumlerden `indicators.py` icindeki yerel hesapla bulunan degerler
ile Spark'inkiler arasindaki en buyuk fark 0,0005'tir (yalnizca yuvarlama).

## Deneyler ve analiz

```
simulation/.venv/Scripts/python simulation/experiments.py --sink file --jobs 8
simulation/.venv/Scripts/python simulation/analyze.py
simulation/.venv/Scripts/python -m unittest discover -s simulation/tests
```

Sonuclar `results/` klasorundedir: `summary.md` (tablolar), `comparison.png` (grafik), `runs.csv`, `summary.csv`.

Kisa ozet (3 tekrar ortalamasi, adaptif / sabit farki):

| Senaryo | Bekleme suresi | Seyahat suresi | Tamamlanan yolculuk |
|---|---|---|---|
| `normal` | +0,2% | 0,0% | +0,2% |
| `yogun_1` | -10,8% | -7,6% | +4,7% |
| `yogun_2` | -4,4% | -3,7% | +3,1% |

Sonuclari yorumlarken:

- `yogun_2`'deki farklar standart sapmaya yakin buyuklukte; 3 tekrar kesin bir istatistiksel sonuc vermez.
- `yogun_2`'de isinlanma sayisi artti (3,3 -> 5,0).
- `results/` kosulari Kafka ve Spark **olmadan** (yerel gosterge hesabi) alinmistir.

### Gercek platformla alinan sonuclar (`results_kafka/`)

Ayni 18 kosu (3 senaryo x sabit/adaptif x 3 tekrar), bu kez olcumler Kafka -> Spark -> ClickHouse hattindan
gecirilerek ve adaptif kararlar Spark'in urettigi gostergelerle verilerek alindi. Komutlar:

```
simulation/.venv/Scripts/python simulation/analyze.py --root simulation/output/kafka --out simulation/results_kafka
CLICKHOUSE_PASSWORD=... simulation/.venv/Scripts/python simulation/pipeline_metrics.py --out simulation/results_kafka
```

Sabit ve adaptif karsilastirmasi (3 tekrar ortalamasi; adaptif - sabit):

| Senaryo | Bekleme suresi | Seyahat suresi | Ort. hiz | Tamamlanan yolculuk | Isinlanma |
|---|---|---|---|---|---|
| `normal` | -0,1% | 0,0% | +0,1% | 0,0% | 3,0 -> 3,0 |
| `yogun_1` | -10,6% (235,7 -> 210,7 sn) | -6,6% | +12,0% | +7,3% | 26,0 -> 19,7 |
| `yogun_2` | -2,6% (186,0 -> 181,1 sn) | -2,6% | +3,4% | +2,5% | 3,3 -> 5,3 |

Yerel hesapla bulunan degerlerle ayni yonde ve benzer buyuklukte (`yogun_1` bekleme -10,8% -> -10,6%).
`yogun_2` farki yine standart sapma icinde; kesin bir iyilesme olarak yorumlanmamalidir.

Boru hatti olcumleri (`results_kafka/pipeline.csv`, 18 kosu, her kosuda 17280 olcum = 48 serit x 360 ornek):

| Olcum | Deger |
|---|---|
| Spark gecikmesi (pencerenin son olcumunun uretilmesinden gostergenin yazilmasina) | ortalama 20,5 sn, p95 yaklasik 22-23 sn |
| Uctan uca gecikme (son olcum -> TraCI'de uygulanan plan degisikligi; 15 anahtarlama) | ortalama 35,8 sn, en fazla 41,4 sn |
| Islenen kayit/saniye, adaptif (simulasyon Spark'i bekler) | yaklasik 28 kayit/sn |
| Islenen kayit/saniye, sabit (simulasyon beklemez, Spark geriden gelir) | yaklasik 210-255 kayit/sn girdi; Spark gecikmesi 45-55 sn'ye cikar |
| Dogruluk (Spark gostergesi ile yerel hesap) | en buyuk fark 0,0005 |

Bu sayilarin anlami ve sinirlari:

- Gecikme, simulasyon saati ile gercek zaman arasindaki iliskiye baglidir: olcumler hizlandirilmis simulasyonda
  uretilir, kosucu her pencere sinirinda Spark'i bekler. Spark'in 30 sn'lik pencere + 10 sn watermark ile
  gostergeyi yazmasi gercek zamanda yaklasik 20 sn surmektedir; bu, platformun (local[2], 2 GB) kapasitesidir.
- Adaptif kosular bu yuzden yaklasik 11 dakika surer (simulasyon 1800 sn); `indicator_wait_s` bu
  bekleme icindir. Her adaptif kosuda 173-174 karar kaydi vardir (177 gosterge, son pencereler karar uretmez).
- Anahtarlama sayisi dusuktur (kosu basina 0-4); esikler yalnizca 101-103 tohumlariyla ayarlanmistir, deney
  tohumlari 1-3'tur.
- Tum kosular tek makinede, tek Spark kapsayicisiyla alinmistir; kosular arasinda Kafka ve Spark
  sifirlanmistir (yukaridaki aciklamaya bakin). Bu, `data-platform/` kodunda degisiklik gerektirmeden yapilmistir.
