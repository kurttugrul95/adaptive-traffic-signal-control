# Rapor [B] bölümleri (yapıştırmaya hazır metin)

Bu dosya, `simulation/rapor_taslagi.md` içindeki `[B]` işaretli yerleri doldurmak içindir. Her başlık,
taslakta değiştirilecek yeri belirtir. Sayıların hepsi bu depodaki çalışan sistemden alınmıştır;
tahmin edilen değer yoktur. Ekran görüntüleri en altta anlatıldığı gibi alınmalıdır.

---

## 1. Taslak satır 36: mimari tablosundaki "ClickHouse, Grafana" satırı

Şu satırın yerine:

```
| ClickHouse, Grafana | Saklama, canlı gösterim `[B]` | B |
```

şunu koyun:

```
| ClickHouse, Grafana | Ham ölçüm, pencere göstergesi ve karar kayıtlarının saklanması (3 tablo); canlı pano | B |
```

## 2. Taslak satır 40–41: Docker Compose paragrafı

`[B: Docker Compose, bellek sınırları ve tek komutla başlatma]` yerine:

> Veri platformu (Kafka, Spark, ClickHouse, Grafana) tek bir Docker Compose dosyasında tanımlıdır ve
> `docker compose up -d` komutuyla başlar. Topic adları, servis adları, portlar, bellek sınırları ve pencere
> ayarları `data-platform/config/platform.env` dosyasından okunur; parolalar Git'e girmeyen `.env` dosyasındadır.
> Konteyner başına bellek sınırları Kafka 1 GB, ClickHouse 2 GB, Spark 2 GB (Spark işi için 1 GB heap) ve
> Grafana 512 MB'tır; toplam üst sınır yaklaşık 5,5 GB'tır ve 16 GB'lık bir bilgisayarda simülasyonla birlikte
> çalışabilir. Spark, kümesiz tek konteynerde (`local[2]`) çalışır. Topic'ler ve ClickHouse tabloları, bir kerelik
> yardımcı servisler tarafından başlangıçta otomatik oluşturulur; Grafana'nın ClickHouse veri kaynağı ve panosu
> dosyadan yüklenir, elle kurulum gerekmez.

## 3. Taslak bölüm 7: "Dashboard ve yeniden çalıştırma"

Başlıktaki `[B]` işaretini kaldırın. `[B: Grafana ekran görüntüleri ... ]` bloğunun yerine:

> ### 7.1 Dashboard
>
> Grafana panosu ("Trafik sinyal kontrolü") ClickHouse tablolarından beslenir ve üstteki koşu seçicisiyle
> (`run_id`) bir koşunun verisini gösterir. Pano 5 saniyede bir yenilenir ve sekiz panelden oluşur:
>
> 1. Kavşakların anlık durumu: her kavşağın son pencere için kuyruk, bekleme, hız ve doluluk değerleri.
> 2. Seçili plan ve yoğunluk: karar servisinin her kavşak için son kararı.
> 3. Ortalama kuyruk uzunluğu (zaman serisi, kavşak başına).
> 4. Ortalama bekleme süresi (zaman serisi, kavşak başına).
> 5. Kontrol değişiklikleri: plan geçişlerinin zamanı, eski ve yeni plan, yoğunluk, gerekçe ve gecikme.
> 6. Uçtan uca gecikme özeti: ortalama, p95, en büyük değer ve karar sayısı.
> 7. İşlenen kayıt/saniye.
> 8. Plan zaman çizelgesi: her kavşakta zaman içinde uygulanan plan.
>
> `[Şekil 7.1: Kavşak durumu, seçili plan ve kuyruk/bekleme panelleri]`
> `[Şekil 7.2: Kontrol değişiklikleri tablosu ve plan zaman çizelgesi]`
> `[Şekil 7.3: Uçtan uca gecikme ve işlenen kayıt/saniye panelleri]`
>
> ### 7.2 Yeniden çalıştırma
>
> Platform, `data-platform/` klasöründe iki komutla ayağa kalkar: `cp .env.example .env` (ardından iki parolanın
> girilmesi) ve `docker compose --env-file .env --env-file config/platform.env up -d`. Ayrıntılı adımlar,
> doğrulama komutları ve sorun giderme `data-platform/README.md` dosyasındadır. Sistem, boş bir klasöre
> klonlanan depodan yalnızca bu README'deki adımlarla Pop!_OS üzerinde sıfırdan kurulmuş ve doğrulanmıştır:
> tüm servisler sağlıklı açılmış, üç topic ve üç tablo kendiliğinden oluşmuş, Grafana veri kaynağı ve pano
> otomatik yüklenmiştir. Uçtan uca denemede tek bir kavşak için 20 ölçüm mesajı (2 şerit, simülasyon saniyesi 0–45)
> gönderilmiş; 20 ölçüm kaydı ve ilk pencere kapanınca 1 gösterge yazılmıştır; Spark'ın hesapladığı değerler elle hesaplananlarla birebir aynı çıkmıştır
> (örneğin ortalama kuyruk 3 + 5 = 8, ortalama bekleme 12 + 20 = 32).
>
> Koşular arasında Kafka topic'leri ve Spark kapsayıcısı sıfırlanmalıdır (bkz. 3.5 ve 5); bu, tek bir genel
> watermark kullanan Spark işinin bilinen sınırlılığıdır. Simülasyon tarafının çalıştırma adımları
> `simulation/README.md` içindedir.

## 4. Taslak satır 183: kaynaklardaki sürümler

`[B: sürümler]` yerine:

> Apache Kafka 3.9.0 (KRaft modu), Apache Spark 3.5.3 (Structured Streaming, `spark-sql-kafka-0-10_2.12:3.5.3`),
> ClickHouse 24.8, Grafana 11.3.0 ve Grafana ClickHouse veri kaynağı eklentisi 4.26.0. Konteyner imajları:
> `apache/kafka:3.9.0`, `apache/spark:3.5.3-python3`, `clickhouse/clickhouse-server:24.8`,
> `grafana/grafana:11.3.0`. Platformun doğrulandığı ortam: Pop!_OS, Docker Engine 29.10.0.

## 5. İsteğe bağlı: 5. bölüme eklenebilecek sınırlılık maddeleri (platform tarafı)

Taslaktaki gecikme maddesi doğrudur ve yeterlidir. Aşağıdakiler platform sınırlılıklarını tamamlar:

- **Tek genel watermark:** Spark işi bir koşunun simülasyon saatini ilerletince, saati yeniden 0'dan başlayan
  sonraki koşunun ölçümleri geç veri sayılıp atılır. Bu yüzden koşular arasında Kafka topic'leri ve Spark
  sıfırlanır; ClickHouse verisi korunur.
- **Son pencere:** Bir pencere, simülasyon saati pencere sonunu 10 sn (watermark) aşınca kapanır. Koşunun son
  penceresi, sonrasında ölçüm gelmezse yazılmayabilir.
- **Yeniden başlatmada tekrar:** Spark konteyneri yeniden oluşturulursa ara durumu kaybolur ve topic baştan
  okunur; temizlenmeden aynı koşu tekrar işlenirse ClickHouse'ta tekrarlanan satırlar oluşur.
- **Tek düğüm:** Kafka tek düğüm ve kopya sayısı 1'dir; Spark kümesizdir. Hata toleransı hedeflenmemiştir.

---

## Ekran görüntüleri nasıl alınacak

Görüntüler, 18 koşunun verisinin bulunduğu bilgisayardan (Developer A'nın ClickHouse'u) alınmalıdır; B'nin
bilgisayarında şu an yalnızca boş, temiz bir sistem vardır.

1. Depoyu güncelleyin (`git pull`, `b/docker-compose-temel` dalı birleştirilmişse `main`). Pano dosyası
   `data-platform/grafana/provisioning/dashboards/traffic-control.json` içindedir.
2. Grafana'yı yeniden başlatın: `docker restart grafana`. Pano otomatik yüklenir.
3. `http://localhost:3000` adresinden `admin` ve `.env` içindeki parolayla girin, **Dashboards → "Trafik sinyal
   kontrolü"** panosunu açın.
4. Sağ üstteki zaman aralığını koşuların yapıldığı günleri kapsayacak şekilde seçin (örneğin **Last 7 days**).
   Zaman serisi grafikleri gerçek saate göre çizilir; aralık koşuyu kapsamazsa grafik boş görünür.
5. **Koşu (run_id)** listesinden bir **adaptif** koşu seçin (örneğin `yogun_1_adaptive_r1`). Fixed koşularda karar
   üretilmediği için karar panelleri boştur. Karşılaştırma için bir fixed koşunun (kuyruk/bekleme grafikleri) görüntüsü
   de alınabilir.
6. Sayfayı üç parça halinde kaydedin (Şekil 7.1: üst iki tablo ve kuyruk/bekleme grafikleri; Şekil 7.2: kontrol
   değişiklikleri ve plan zaman çizelgesi; Şekil 7.3: gecikme ve kayıt/saniye panelleri). Her görüntüde seçili
   koşunun adı ve zaman aralığı görünmelidir.
7. Ekran görüntüsü tek başına yetmez: gecikme ve karşılaştırma sayıları raporda tablo/grafik olarak da yer
   almalıdır (bu, `simulation/results_kafka/` altındaki dosyalardan gelir).
