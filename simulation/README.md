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
- Isik planlari `netconvert`'in urettigi sabit sureli planlardir (dongu 90 sn). Sabit sureli kosularda bunlar
  oldugu gibi kullanilir, adaptif kosularda karar servisi bu planlarin yerine onceden tanimli planlari uygular.

### Isikli kavsaklar

Agda 7 isik programi var. Yerel koordinatlar (x, y) metredir, sol alt kose (0, 0).

| # | Konum (x, y) | Gelen kenar / serit | Faz | Not |
|---|---|---|---|---|
| 1 | 221, 221 | 3 / 3 | 4 | guney |
| 2 | 168, 326 | 6 / 10 | 12 | |
| 3 | 414, 347 | 4 / 7 | 8 | #2'ye 200-227 m |
| 4 | 49, 602 | 2 / 3 | 4 | bati |
| 5 | 242, 658 | 8 / 14 | 10 | **merkez**, Gazanfer Bilge Blv. x Cumhuriyet/Ataturk (Milli Irade Meydani cevresi) |
| 6 | 362, 661 | 3 / 5 | 6 | Ataturk Blv. / Gelibolu Sk. / Sehit Rafet Karacan Blv., #5'e 53-69 m |
| 7 | 191, 987 | 4 / 8 | 4 | kuzey, Gazanfer Bilge Blv. x Turan Gunes Cd., #5'e 280 m |

#2 - #7 arasindaki alti kavsak arac yolundan birbirine ulasabilir (600 m altindaki en kisa yol olculdu: 53-558 m).
#1'e yalnizca #2'den 586 m ile ulasilir, #1'den diger kavsaklara 600 m icinde yol bulunmadi.

Karar servisinin yonetecegi uc kavsak onerisi: **#5, #6, #7** (Milli Irade Meydani cevresi ve kuzeye giden ana cadde).
Bu secim deney tasariminda kesinlesir. Kesinlesince `intersection_id` adlari ve serit listeleri
`contracts/messages.md` bolum 8'e PR ile bildirilir. SUMO'daki gercek kimlikler cok uzun oldugundan
(`cluster_5696237808_...`) `intersection_id` icin `junction_1`, `junction_2`, `junction_3` gibi kisa adlar kullanilacak
ve eslesme bir ayar dosyasinda tutulacaktir.

### Dogrulama

- Rastgele trafikle 600 sn'lik deneme: 380 arac girdi, 2 isinlanma, calisma suresi 0,3 sn.
- Ag cizilip gozle kontrol edildi; sahte tek kollu isik kalmadi.
- Bilinen kisit: kirpilmis agin uclarinda bazi yonler baglanmiyor. Rota uretirken `--validate` ile gecersiz rotalar elenmelidir.
