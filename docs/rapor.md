# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

## Özet

Bu çalışmada, OpenStreetMap'ten alınan gerçek bir yol ağında (Kocaeli/İzmit, Milli İrade Meydanı çevresi, üç bağlantılı
ışıklı kavşak) SUMO ile üretilen trafik ölçümleri Apache Kafka, Spark Structured Streaming ve ClickHouse üzerinden
işlenmiş, hesaplanan yoğunluk göstergelerine göre sinyal planı eşik tabanlı bir karar servisiyle değiştirilmiştir.
Makine öğrenmesi kullanılmamıştır. Üç senaryo (normal, yoğun_1, yoğun_2) sabit süreli ve adaptif kontrolle, aynı rota
dosyası ve süreyle, üçer tekrar çalıştırılmıştır (toplam 18 koşu). Yoğun_1 senaryosunda adaptif kontrol ortalama bekleme
süresini %10,6, seyahat süresini %6,6 azaltmış, tamamlanan yolculuk sayısını %7,3 artırmıştır. Yoğun_2'de iyileşme
%2,6 ile standart sapma sınırındadır. Gösterge hesabı ile karar uygulaması arasındaki uçtan uca gecikme ortalama
35,8 sn, en fazla 41,4 sn ölçülmüştür.

## 1. Giriş

Sabit süreli sinyal planları talep değişimine uyum sağlamaz. Amaç, trafik göstergelerini gerçek zamanlı bir veri
hattında hesaplayıp, yüksek yoğunluk sürdüğünde önceden tanımlı bir plana geçen basit ve açıklanabilir bir kontrol
katmanının, sabit plana göre etkisini ölçmektir. Kontrol kararları simülasyonun içinde değil, ayrı bir karar
servisinde verilir.

## 2. Sistem mimarisi

![Sistem mimarisi ve veri akışı](gorseller/mimari.png)

**Şekil 1** — Sistem mimarisi ve veri akışı.

| Bileşen | Görev | Sorumlu |
|---|---|---|
| SUMO + TraCI | Simülasyon, her 5 sn'de gelen şerit başına ölçüm (Mesaj 1) | A |
| Kafka (`traffic.measurements`, `traffic.indicators`, `traffic.decisions`) | Mesaj taşıma | B |
| Spark | 30 sn'lik pencerelerde kavşak göstergeleri | B |
| ClickHouse 24.8 | Ham ölçüm, gösterge ve karar kayıtları | B |
| Grafana 11.3.0 | Canlı pano | B |
| Karar servisi | Gösterge → karar (`keep`/`switch`) → TraCI | A |

Servis, topic ve eşik adları yapılandırma dosyalarındadır (`simulation/config.toml`, `data-platform/config/`),
koda gömülü değildir. Mesaj biçimleri `contracts/messages.md` içinde tanımlıdır.

Bütün servisler Docker Compose ile tek komutla başlar (bkz. kök `README.md`). Sürümler: Apache Kafka 3.9.0 (tek düğüm,
KRaft), Spark 3.5.3 (`local[2]`), ClickHouse 24.8, Grafana 11.3.0, SUMO 1.28.0, Python 3.12. 16 GB'lık bilgisayar için
bellek sınırları: Kafka 1 GB, ClickHouse 2 GB, Spark 2 GB, Grafana 0,5 GB, simülasyon 1 GB.

### 2.1 Kullanılan üçüncü taraf yazılım ve kütüphaneler

| Yazılım / kütüphane | Sürüm | Kullanım amacı |
|---|---|---|
| Eclipse SUMO (`netconvert`, `duarouter`, `randomTrips.py`, `tlsCycleAdaptation.py`) | 1.28.0 | Ağ üretimi, talep üretimi, sabit planlar, simülasyon |
| traci, sumolib (Python) | 1.28.0 | Simülasyondan okuma ve sinyal kontrolü |
| kafka-python | 2.3.3 | Kafka üreticisi ve tüketicisi |
| matplotlib | 3.11 | Karşılaştırma grafiği |
| Apache Kafka | 3.9.0 | Mesaj taşıma |
| Apache Spark (PySpark) | 3.5.3 | Pencereli akış işleme |
| spark-sql-kafka-0-10 | 3.5.3 | Spark–Kafka bağlantısı |
| ClickHouse | 24.8 | Kayıt ve sorgulama |
| Grafana | 11.3.0 | Canlı pano |
| `grafana-clickhouse-datasource` eklentisi | 4.26.0 | Grafana–ClickHouse bağlantısı |
| Docker, Docker Compose | — | Servislerin paketlenmesi ve başlatılması |

Harita verisi: © OpenStreetMap contributors (ODbL), Overpass API ile indirilmiştir.

## 3. Yöntem

### 3.1 Yol ağı
Ağ, Overpass API ile indirilen OSM verisinden (© OpenStreetMap contributors, ODbL) `netconvert` ile üretilmiştir
(yaklaşık 570 m × 1100 m, yalnızca otomobil yolları). OSM'de kol kol ayrı etiketli sinyaller elle birleştirilmiş,
kavşak içi sinyalsiz düğümler kavşağa katılmıştır; aksi hâlde yoğun talepte araçların yaklaşık %14'ü kavşakta
kilitlenip ışınlanmıştır. Ölçülen ve yönetilen üç kavşak: `junction_1` (merkez, 11 gelen kenar, 21 şerit),
`junction_2` (53–69 m doğuda) ve `junction_3` (yaklaşık 280 m kuzeyde).

### 3.2 Senaryolar

| Senaryo | Talep (1800 sn) | Araç |
|---|---|---|
| normal | 3 sn'de bir araç | 600 |
| yoğun_1 | 2 sn'de bir araç | 900 |
| yoğun_2 | normal + 600–1200 sn arasında iki yönden ani yığılma | 775 |

Sabit ve adaptif koşular aynı rota dosyasını, süreyi ve başlangıç koşullarını kullanır. Her biri SUMO tohumları
1, 2, 3 ile üç kez çalıştırılmıştır.

### 3.3 Sabit plan
Sabit plan, normal senaryonun talebinden Webster yöntemiyle (`tlsCycleAdaptation.py`) hesaplanmıştır. Varsayılan 90 sn
planına göre normal talepte bekleme süresi yaklaşık yarıya indiği için karşılaştırma zayıf bir plana değil makul bir
plana karşı yapılır.

### 3.4 Göstergeler ve karar kuralı
Spark, her kavşak için 30 sn'lik pencerelerde ortalama kuyruk uzunluğu, ortalama bekleme süresi, ortalama hız ve
doluluk hesaplar. Burada "kuyruk" ve "bekleme" kavşağın bütün gelen şeritlerindeki toplamların pencere ortalamasıdır
(bekleme süresi araç başına değil, kavşaktaki araçların toplam bekleme süresidir; bölüm 4.1'deki araç başına değerler
SUMO `tripinfo` çıktısından gelir). Karar servisi (`controller.py`):

- `avg_queue_length ≥ high_on` olan 3 ardışık pencere → `plan_high` (yoğun_1 talebinden Webster ile hesaplanmış plan);
- `plan_high` iken `avg_queue_length < high_off` olan 3 ardışık pencere → `plan_default` (histerezis);
- iki değişiklik arasında en az 120 sn (minimum kontrol aralığı);
- değişiklik, mevcut döngü başa döndüğünde uygulanır (sinyal aniden atlamaz).

| Kavşak | high_on | high_off | low_below |
|---|---|---|---|
| junction_1 | 18 | 10 | 6 |
| junction_2 | 8 | 4 | 2 |
| junction_3 | 8 | 4 | 2 |

Eşikler yalnızca ayar tohumları 101–103 ile seçilmiştir; raporlanan koşular 1–3 tohumlarını kullanır.

### 3.5 Deney düzeneği
Koşular tek makinede (Windows 11, 16 GB) Kafka → Spark → ClickHouse hattından geçirilerek alınmıştır. Spark işi tek
bir genel watermark kullandığı için her koşudan önce Kafka konuları ve Spark kapsayıcısı sıfırlanmıştır. Adaptif
modda koşucu her 30 sn'lik pencere sınırında bir önceki pencerenin göstergelerini en fazla `indicator_wait_s` = 10 sn
(gerçek zaman) bekler. Ölçümde göstergeler çoğunlukla bu süreden geç gelmiş, kararların yaklaşık %95'i bir pencere
(30 simülasyon saniyesi) eski göstergeyle, yani pencere kapandıktan 60 sn sonra alınmıştır. Sonuçlar bu gecikmeli
kontrolün sonuçlarıdır; gecikme donanım hızına bağlı olduğu için başka bir bilgisayarda kararların zamanı ve
sonuçlar bir miktar değişebilir.

## 4. Bulgular

### 4.1 Sabit ve adaptif karşılaştırma
Değerler 3 tekrarın ortalaması ± standart sapmadır. Değişim = (adaptif − sabit) / sabit.

**Tablo 1 — normal**

| Metrik | Sabit | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn/araç) | 67,92 ± 9,43 | 67,87 ± 9,37 | −0,1% |
| Kuyruk (araç, 3 kavşak toplamı) | 13,98 ± 2,21 | 13,96 ± 2,19 | −0,1% |
| Seyahat süresi (sn/araç) | 158,46 ± 10,10 | 158,46 ± 10,11 | 0,0% |
| Duruş sayısı (araç başına) | 3,00 ± 0,36 | 2,99 ± 0,35 | −0,3% |
| Ortalama hız (m/s) | 5,82 ± 0,43 | 5,82 ± 0,43 | +0,1% |
| Tamamlanan yolculuk (throughput) | 530,0 ± 8,3 | 530,0 ± 8,3 | 0,0% |

**Tablo 2 — yoğun_1**

| Metrik | Sabit | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn/araç) | 235,74 ± 10,06 | 210,74 ± 3,29 | −10,6% |
| Kuyruk (araç) | 59,56 ± 3,83 | 58,34 ± 1,07 | −2,0% |
| Seyahat süresi (sn/araç) | 325,63 ± 10,67 | 304,01 ± 4,66 | −6,6% |
| Duruş sayısı | 5,25 ± 0,11 | 5,36 ± 0,11 | +2,0% |
| Ortalama hız (m/s) | 2,25 ± 0,10 | 2,52 ± 0,03 | +12,0% |
| Tamamlanan yolculuk | 558,3 ± 12,8 | 599,3 ± 2,4 | +7,3% |
| Işınlanma | 26,0 ± 0,8 | 19,7 ± 3,4 | −24,4% |

**Tablo 3 — yoğun_2**

| Metrik | Sabit | Adaptif | Değişim |
|---|---|---|---|
| Bekleme süresi (sn/araç) | 186,00 ± 8,01 | 181,12 ± 7,19 | −2,6% |
| Kuyruk (araç) | 62,26 ± 2,02 | 61,57 ± 2,16 | −1,1% |
| Seyahat süresi (sn/araç) | 287,93 ± 5,76 | 280,52 ± 6,19 | −2,6% |
| Duruş sayısı | 5,50 ± 0,10 | 5,14 ± 0,11 | −6,5% |
| Ortalama hız (m/s) | 2,84 ± 0,08 | 2,94 ± 0,08 | +3,4% |
| Tamamlanan yolculuk | 542,0 ± 13,4 | 555,3 ± 7,7 | +2,5% |
| Işınlanma | 3,3 ± 1,3 | 5,3 ± 2,4 | +60,0% |

![Sabit ve adaptif karşılaştırma](gorseller/karsilastirma.png)

**Şekil 2** — Sabit ve adaptif kontrol karşılaştırması.

Adaptif kontrol, kuyruk eşiğini aşan yoğun_1 senaryosunda (koşu başına 2–4 plan değişikliği) belirgin fark yaratmıştır.
Normal senaryoda eşik aşılmadığı için plan değişmemiş (koşularda 0–1 değişiklik), sonuçlar aynıdır; bu beklenen
davranıştır.

### 4.2 Uçtan uca gecikme ve işlem hızı
(`simulation/results_kafka/pipeline.csv`, 18 koşu.)

| Ölçüm | Değer |
|---|---|
| Spark gecikmesi (pencerenin son ölçümü → gösterge yazımı) | ortalama 20,5 sn, p95 ≈ 22–23 sn |
| Uçtan uca gecikme (pencerenin son ölçümü → TraCI'de uygulanan plan değişikliği; 15 anahtarlama) | ortalama 35,8 sn, en fazla 41,4 sn |
| İşlenen kayıt/sn, adaptif (simülasyon Spark'ı bekler) | ≈ 28 |
| İşlenen kayıt/sn, sabit (simülasyon beklemez) | ≈ 210–255 girdi; Spark gecikmesi 45–55 sn'ye çıkar |
| Doğruluk (Spark göstergesi ile yerel hesap) | en büyük fark 0,0005 |

**Veri akışının sürekliliği.** Raporlanan 18 koşunun her birinde beklenen 17280 ölçümün (48 şerit × 360 örnek) tamamı
ClickHouse'a yazılmıştır (toplam 311040 kayıt, kayıp yok). Her koşuda 177 gösterge üretilmiştir; 1800 saniyelik koşunun
60 penceresinden sonuncusu, watermark'ı ilerletecek yeni veri gelmediği için kapanmaz (59 pencere × 3 kavşak).

## 5. Tartışma ve sınırlılıklar

- **İstatistiksel güç:** Her koşul için üç tekrar vardır. Yoğun_1'deki fark standart sapmanın çok üstündedir; yoğun_2'deki
  (−%2,6) fark standart sapma düzeyindedir ve kesin bir iyileşme olarak yorumlanmamalıdır.
- **Işınlanma:** Yoğun_2'de ışınlanma sayısı arttı (3,3 → 5,3); kontrolün kavşakta kilitlenmeyi artırmış olabileceği
  not edilmelidir. Işınlanan araçlar sürelerden kısmen dışarıda kalır.
- **Duruş sayısı:** Yoğun_1'de adaptif planda araç başına duruş %2 arttı; iyileşme bekleme ve hızdadır.
- **Eşik ayarı:** Eşikler elle ve yalnızca 101–103 tohumlarıyla seçilmiştir; optimize edilmemiştir. Koşu başına
  anahtarlama sayısı düşüktür.
- **Gecikme:** Ölçülen Spark gecikmesi (≈ 20 sn) `local[2]`, 2 GB sınırlı tek makinedeki işlem süresini ve koşucunun
  pencere sınırlarındaki beklemelerini birlikte içerir. Değerler bu donanım ve bu düzenek için geçerlidir.
- **Gösterge yaşı:** Kararlar çoğunlukla bir pencere eski göstergeyle alınmıştır (bölüm 3.5). `indicator_wait_s`
  artırılarak gecikmesiz kontrol denenebilir; bu durumda koşular uzar. Bu deney yapılmamıştır.
- **Tek genel watermark:** Spark işi bir koşunun simülasyon saatini ilerletince, saati yeniden 0'dan başlayan sonraki
  koşunun ölçümleri geç veri sayılıp atılır. Bu yüzden koşular arasında Kafka konuları ve Spark sıfırlanır;
  ClickHouse verisi korunur.
- **Yeniden başlatmada tekrar:** Spark kapsayıcısı yeniden oluşturulursa ara durumu kaybolur ve konular baştan okunur;
  aynı koşunun verisi temizlenmeden tekrar işlenirse ClickHouse'ta yinelenen satırlar oluşur.
- **Tek düğüm:** Kafka tek düğümlüdür (kopya sayısı 1), Spark kümesizdir; hata toleransı hedeflenmemiştir.
- **Kapsam:** Tek bölge, üç kavşak ve 1800 sn'lik senaryolar. Genelleme için farklı ağlar ve daha çok tekrar gerekir.

## 6. Sonuç

Eşik tabanlı, histerezisli ve minimum aralıklı bir karar servisi, yüksek talepte (yoğun_1) bekleme süresini yaklaşık
%10, seyahat süresini %6,6 azaltmış, normal talepte sabit planla aynı sonucu vermiştir. Tüm veri hattı (Kafka, Spark,
ClickHouse) üzerinden ölçülen uçtan uca gecikme ortalama 36 sn'dir. Hafif yoğun ani yığılmada (yoğun_2) kazanç küçüktür
ve istatistiksel olarak kesin değildir.

## 7. Dashboard ve yeniden çalıştırma

Grafana panosu ("Trafik sinyal kontrolü") seçilen koşu için üç kavşağın son durumunu, seçili planı ve yoğunluk
düzeyini, kuyruk ve bekleme grafiklerini, plan geçişlerini, uçtan uca gecikmeyi, işlenen kayıt/saniyeyi ve kavşak
başına plan zaman çizelgesini gösterir.

![Kavşak durumu, seçili plan, kuyruk ve bekleme](gorseller/pano_durum.jpg)

**Şekil 3** — Kavşakların anlık durumu, seçili plan, kuyruk ve bekleme grafikleri (yoğun_1, adaptif, tekrar 2).
Panodaki kuyruk ve bekleme değerleri kavşak toplamlarıdır (bölüm 3.4).

![Plan geçişleri, gecikme ve zaman çizelgesi](gorseller/pano_gecisler.jpg)

**Şekil 4** — Kontrol değişiklikleri, uçtan uca gecikme, işlenen kayıt/saniye ve plan zaman çizelgesi (aynı koşu).
Zaman çizelgesinde `junction_1` ve `junction_2` satırları kesintisiz şerit yerine ince çizgiler hâlinde çizilmektedir;
plan geçişlerinin doğru listesi üstteki tablodadır.

Veri platformunun temiz kurulumu ayrıca denenmiştir. Bütün sistemin (simülasyon dahil) tek komutla açılıp bir adaptif
koşuyu tamamladığı geliştirme bilgisayarında doğrulanmıştır. Çalıştırma adımları kök `README.md` içindedir.

## Kaynaklar

- OpenStreetMap contributors. OpenStreetMap veri tabanı (ODbL). <https://www.openstreetmap.org/copyright>
- Lopez, P. A. ve ark. Microscopic Traffic Simulation using SUMO. IEEE ITSC, 2018.
- Webster, F. V. Traffic Signal Settings. Road Research Technical Paper No. 39, HMSO, 1958.
- Apache Kafka 3.9 belgeleri, <https://kafka.apache.org/documentation/>
- Apache Spark 3.5.3 Structured Streaming kılavuzu, <https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html>
- ClickHouse belgeleri, <https://clickhouse.com/docs>
- Grafana belgeleri, <https://grafana.com/docs/>
