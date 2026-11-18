# Mesaj Sozlesmesi (Surum 1)

Bu dosya, `simulation/` (Developer A) ile `data-platform/` (Developer B) arasindaki
Kafka mesajlarinin tek ve baglayici tanimidir. Degisiklik yapmak icin Pull Request
acilir ve **diger tarafin onayi** alinir. Bozucu degisikliklerde `schema_version`
artirilir.

## 1. Genel kurallar

- Mesaj bicimi: **JSON**, UTF-8, tek satir.
- Alan adlari: `snake_case`.
- Birimler alan adinin sonunda yazilir: `_s` saniye, `_ms` milisaniye, `_mps` metre/saniye.
- Zaman damgalari (`*_ts_ms`): UTC, 1970'ten beri gecen **milisaniye** (gercek saat).
- `sim_time_s` ve `*_sim_s`: simulasyon saati (SUMO), saniye.
- Her mesajda `schema_version` bulunur. Su an: `1`.
- Okuyan taraf, tanimadigi ek alanlari **yok sayar**. Yeni alan eklemek (silmeden) surumu bozmaz,
  yine de PR ile sozlesmeye yazilir.
- Kafka mesaj anahtari (key): `intersection_id`. Boylece ayni kavsagin mesajlari sirali kalir.
- Topic adlari ve pencere uzunlugu **kod icine gomulmez**, ayar dosyasindan okunur.
  Varsayilan degerler bu dosyada yazilidir.

## 2. Topic'ler

| Topic (varsayilan ad) | Yazan | Okuyan | Icerik |
|---|---|---|---|
| `traffic.measurements` | A (SUMO/TraCI uretici) | B (Spark) | Her gelen serit icin ham olcum |
| `traffic.indicators`   | B (Spark)              | A (karar servisi), B (ClickHouse) | Kavsak basina pencere ozeti |
| `traffic.decisions`    | A (karar servisi)      | B (ClickHouse) | Alinan kararlar ve uygulama zamani |

Ayrica B, `traffic.measurements` mesajlarini ham veri olarak ClickHouse'a yazar.

## 3. Sabit degerler (enum)

| Alan | Gecerli degerler |
|---|---|
| `control_mode` | `fixed`, `adaptive` |
| `decision` | `keep`, `switch` |
| `density_level` | `low`, `medium`, `high` |
| `scenario` | `normal`, `yogun_1`, `yogun_2` (A haritadan sonra kesinlestirir, degisirse PR ile guncellenir) |

`run_id` bicimi: `<scenario>_<control_mode>_r<n>`. Ornek: `normal_adaptive_r1`.
Ayni deney kosusundaki butun mesajlar ayni `run_id`'yi tasir.

## 4. Mesaj 1: Olcum (`traffic.measurements`)

Her kavsagin her **gelen seridi** icin, her **5 simulasyon saniyesinde** bir mesaj.

| Alan | Tip | Anlam |
|---|---|---|
| `schema_version` | int | Sozlesme surumu (`1`) |
| `run_id` | string | Deney kosusu adi |
| `scenario` | string | Senaryo adi |
| `control_mode` | string | `fixed` veya `adaptive` |
| `intersection_id` | string | Kavsak adi |
| `lane_id` | string | Serit adi |
| `sim_time_s` | float | Simulasyon saati |
| `vehicle_count` | int | Seritteki arac sayisi |
| `queue_length` | int | Duran arac sayisi (hizi cok dusuk olanlar) |
| `waiting_time_s` | float | Seritteki araclarin toplam bekleme suresi |
| `mean_speed_mps` | float | Ortalama hiz |
| `occupancy` | float | Serit doluluk orani, 0-1 arasi |
| `current_plan_id` | string | O anda uygulanan sinyal plani |
| `event_ts_ms` | int | Olcumun alindigi gercek saat |

Ornek:

```json
{"schema_version":1,"run_id":"normal_adaptive_r1","scenario":"normal","control_mode":"adaptive","intersection_id":"junction_1","lane_id":"edge_12_0","sim_time_s":120.0,"vehicle_count":7,"queue_length":4,"waiting_time_s":38.0,"mean_speed_mps":2.1,"occupancy":0.31,"current_plan_id":"plan_low","event_ts_ms":1766400000123}
```

## 5. Mesaj 2: Gosterge (`traffic.indicators`)

Her kavsak icin, her **pencere** icin bir mesaj. Varsayilan pencere: **30 simulasyon saniyesi**,
birbirinin ustune binmeyen (tumbling) pencereler. Pencereler `sim_time_s`'ye gore hesaplanir.

| Alan | Tip | Anlam |
|---|---|---|
| `schema_version` | int | `1` |
| `run_id`, `scenario`, `control_mode`, `intersection_id` | string | Mesaj 1 ile ayni |
| `window_start_sim_s` | float | Pencere basi (simulasyon saati) |
| `window_end_sim_s` | float | Pencere sonu (simulasyon saati) |
| `avg_queue_length` | float | Her olcum aninda kavsagin tum gelen seritlerindeki `queue_length` toplanir, pencere icindeki bu toplamlarin ortalamasi |
| `avg_waiting_time_s` | float | Ayni yontemle `waiting_time_s` toplaminin pencere ortalamasi |
| `avg_speed_mps` | float | Arac sayisiyla agirliklandirilmis ortalama hiz |
| `avg_occupancy` | float | Pencere icindeki tum serit ve olcumlerin doluluk ortalamasi |
| `vehicle_count` | float | Her olcum aninda kavsaktaki toplam arac sayisinin pencere ortalamasi |
| `max_event_ts_ms` | int | Pencerede kullanilan olcumlerin en yeni `event_ts_ms` degeri |
| `produced_ts_ms` | int | Spark'in bu mesaji urettigi gercek saat |

Not: Toplama tanimlari (ozellikle ortalama bekleme suresi) ilk entegrasyonda (Faz 4) gercek
veriyle dogrulanir. Degisirse PR ile bu dosya guncellenir.

Ornek:

```json
{"schema_version":1,"run_id":"normal_adaptive_r1","scenario":"normal","control_mode":"adaptive","intersection_id":"junction_1","window_start_sim_s":90.0,"window_end_sim_s":120.0,"avg_queue_length":9.5,"avg_waiting_time_s":62.0,"avg_speed_mps":3.4,"avg_occupancy":0.28,"vehicle_count":21.0,"max_event_ts_ms":1766400000123,"produced_ts_ms":1766400001890}
```

## 6. Mesaj 3: Karar (`traffic.decisions`)

Karar servisi, her **gosterge mesaji** icin bir karar uretir ("degistir" veya "ayni kal").
`control_mode` degeri `fixed` olan kosularda **karar mesaji uretilmez**
(olcum ve gosterge mesajlari yine uretilir, boylece karsilastirma verisi saklanir).

| Alan | Tip | Anlam |
|---|---|---|
| `schema_version` | int | `1` |
| `run_id`, `scenario`, `control_mode`, `intersection_id` | string | Ayni |
| `sim_time_s` | float | Kararin simulasyon saati |
| `decision` | string | `keep` veya `switch` |
| `from_plan_id` | string | Onceki plan |
| `to_plan_id` | string | Yeni plan (`keep` ise `from_plan_id` ile ayni) |
| `density_level` | string | `low`, `medium`, `high` |
| `reason` | string | Kisa aciklama (ornek: "3 ardisik pencerede yuksek yogunluk") |
| `source_max_event_ts_ms` | int | Karara temel olan gosterge mesajinin `max_event_ts_ms` degeri |
| `applied_ts_ms` | int veya null | Planin SUMO'ya uygulandigi gercek saat (`keep` ise `null`) |

Ornek:

```json
{"schema_version":1,"run_id":"normal_adaptive_r1","scenario":"normal","control_mode":"adaptive","intersection_id":"junction_1","sim_time_s":120.0,"decision":"switch","from_plan_id":"plan_low","to_plan_id":"plan_high","density_level":"high","reason":"3 ardisik pencerede yuksek yogunluk","source_max_event_ts_ms":1766400000123,"applied_ts_ms":1766400002450}
```

## 7. Gecikme olcumu

Uctan uca gecikme (dokumanin istedigi olcu):

```
uctan_uca_gecikme_ms = applied_ts_ms - source_max_event_ts_ms
```

Parcalar (ClickHouse'ta hesaplanir):

- Spark isleme suresi: `produced_ts_ms - max_event_ts_ms`
- Karar ve uygulama suresi: `applied_ts_ms - produced_ts_ms`

Iki tarafin saatleri ayni bilgisayarda calistigi icin gercek saatler karsilastirilabilir
(deneyler tek bilgisayarda kosulacaktir).

## 8. Acik konular

- Kavsak, serit ve plan adlari: A haritayi hazirlayinca bildirir, ornekler guncellenir.
- Yogunluk esikleri ve plan sureleri: A'nin karar servisi dokumani (`docs/`) icinde tanimlanir.
- Toplama tanimlari (Mesaj 2): Faz 4'te gercek veriyle dogrulanir.
- Adaptif modda simulasyon hizi ve karar gecikmesi: SUMO'yu yavaslatma veya her pencerede karari bekleme secenekleri Faz 5'te A ve B birlikte kararlastirir.
- Arac bazli metrikler (seyahat suresi, throughput, durus sayisi): SUMO'nun tripinfo ciktisindan gelir, kosu bitince ClickHouse'a dosyadan toplu yuklenir.
- occupancy: SUMO yuzde (0-100) verir, A tarafinda 100'e bolunerek 0-1 yapilir.