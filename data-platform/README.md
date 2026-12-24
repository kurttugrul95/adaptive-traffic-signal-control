# data-platform

Veri platformu: simülasyondan gelen trafik ölçümlerini alır, 30 saniyelik pencerelerle özetler,
saklar ve canlı gösterir. Tek bir `docker compose` komutuyla başlar.

```
Simülasyon → Kafka → Spark → ClickHouse → Grafana
                       └──→ Kafka (traffic.indicators) → karar servisi
```

Mesaj biçimleri ve topic adları: [`../contracts/messages.md`](../contracts/messages.md).

## Servisler

| Servis | Sürüm | Görevi | Ana bilgisayardaki adres |
|---|---|---|---|
| `kafka` | Apache Kafka 3.9.0 (tek düğüm, KRaft) | Mesaj taşıma, 3 topic | `localhost:9092` |
| `clickhouse` | ClickHouse 24.8 | Ham ölçüm, gösterge ve karar kayıtları | HTTP `localhost:8123`, native `localhost:9000` |
| `spark` | Spark 3.5.3 (tek container, `local[2]`) | Pencere hesabı ve yazma | yok (içeride çalışır) |
| `grafana` | Grafana 11.3.0 + ClickHouse eklentisi 4.x | Canlı pano | `http://localhost:3000` |

Bir seferlik yardımcı servisler (işi bitirip kapanır): `kafka-init` (topic'leri oluşturur),
`clickhouse-init` (tabloları oluşturur).

Topic adları, servis adları, portlar ve bellek sınırları `config/platform.env` dosyasındadır, kod içine
yazılmamıştır. Parolalar Git'e girmeyen `.env` dosyasındadır.

## Gereksinimler

- Docker Engine ve Docker Compose v2 (`docker compose version` çalışmalı).
- Boş yaklaşık 6 GB RAM (Kafka 1 GB, ClickHouse 2 GB, Spark 2 GB, Grafana 0,5 GB sınırlıdır).
- İlk çalıştırmada internet (imajlar, Spark'ın Kafka paketi, Grafana'nın ClickHouse eklentisi iner).
- Şu portların boş olması: 9092, 8123, 9000, 3000.

## Çalıştırma

Aşağıdaki komutlar `data-platform/` klasöründe çalıştırılır.

1. Parola dosyasını oluşturun:

   ```bash
   cp .env.example .env
   ```

2. `.env` dosyasını bir editörle açıp `CLICKHOUSE_PASSWORD` ve `GRAFANA_ADMIN_PASSWORD` içindeki
   `CHANGE_ME` değerlerini kendi parolalarınızla değiştirin (boşluk, `$` ve `#` kullanmayın).

3. Her şeyi başlatın:

   ```bash
   docker compose --env-file .env --env-file config/platform.env up -d
   ```

   İlk seferde indirmeler nedeniyle birkaç dakika sürer.

4. Durumu kontrol edin. `kafka` ve `clickhouse` `healthy`, `spark` ve `grafana` `Up` olmalı;
   `kafka-init` ve `clickhouse-init` `Exited (0)` ile kapanmış olmalıdır:

   ```bash
   docker compose --env-file .env --env-file config/platform.env ps -a
   ```

5. Topic'lerin ve tabloların oluştuğunu doğrulayın:

   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   ```

   ```bash
   docker exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database "$CLICKHOUSE_DB" -q "SHOW TABLES"'
   ```

   Beklenen: `traffic.decisions`, `traffic.indicators`, `traffic.measurements` topic'leri
   (Spark çalıştıktan sonra Kafka'nın iç topic'i `__consumer_offsets` de listelenir) ve
   `decisions`, `indicators`, `measurements` tabloları.

## Grafana

1. Tarayıcıda `http://localhost:3000` adresini açın.
2. Kullanıcı adı `admin` (`GRAFANA_ADMIN_USER`), parola `.env` içindeki `GRAFANA_ADMIN_PASSWORD`.
3. **Dashboards → "Trafik sinyal kontrolü"** panosunu açın. ClickHouse veri kaynağı ve pano
   otomatik tanımlanır (`grafana/provisioning/`).
4. Üstteki **Koşu (run_id)** listesinden bir koşu seçin. Liste en yeni koşuyla başlar.

Pano şunları gösterir: kavşakların anlık durumu (son pencere), seçili plan ve yoğunluk, ortalama kuyruk
ve bekleme grafikleri, plan geçişleri tablosu, kavşak başına plan zaman çizelgesi, uçtan uca gecikme
özeti ve işlenen kayıt/saniye. Grafikler gerçek saate göre çizilir; zaman aralığını sağ üstten ayarlayın.

## Veri akışı ve tablolar

- Üretici (simülasyon) ölçümleri `traffic.measurements` topic'ine yazar. Spark bunları okur.
- Spark ham ölçümleri `measurements` tablosuna yazar.
- Spark kavşak başına 30 sn'lik (simülasyon saati) pencereleri hesaplar; pencere kapanınca sonucu
  `traffic.indicators` topic'ine ve `indicators` tablosuna **bir kez** yazar.
- Karar servisi `traffic.decisions` topic'ine yazar. Spark bunları `decisions` tablosuna aktarır.
- Gecikme sütunları tabloda hazır hesaplanır: `indicators.spark_latency_ms` (Spark işleme süresi) ve
  `decisions.end_to_end_latency_ms` (uçtan uca gecikme; `keep` kararlarında boştur).

Ayarlar: pencere uzunluğu `WINDOW_SECONDS=30`, geç gelen ölçüm için bekleme `WATERMARK_SECONDS=10`
(`config/platform.env`). Uçtan uca gecikmenin büyük kısmı bu pencere ve bekleme süresinden gelir.

## Örnek sorgu

Seçili koşunun uçtan uca gecikme özeti:

```bash
docker exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database "$CLICKHOUSE_DB" -q "SELECT run_id, round(avg(end_to_end_latency_ms)) AS ortalama_ms, max(end_to_end_latency_ms) AS en_buyuk_ms, count() AS anahtarlama FROM decisions WHERE decision = '"'"'switch'"'"' GROUP BY run_id"'
```

## Yeni koşudan önce sıfırlama (önemli sınırlılık)

Spark işi **tek bir genel watermark** kullanır. Bir koşu simülasyon saatini ilerlettikten sonra, saati
yeniden 0'dan başlayan bir sonraki koşunun ölçümleri "geç veri" sayılıp atılır ve gösterge üretilmez.
Bu yüzden her koşudan önce Kafka topic'leri ve Spark sıfırlanmalıdır (ClickHouse verisi korunur).
`simulation/kafka_experiments.py` bunu otomatik yapar. Elle yapmak için:

```bash
docker compose --env-file .env --env-file config/platform.env rm -sf spark
```

```bash
for t in traffic.measurements traffic.indicators traffic.decisions; do docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t; done
```

```bash
docker compose --env-file .env --env-file config/platform.env up -d spark
```

Üçüncü komut `kafka-init` aracılığıyla topic'leri yeniden oluşturur.

Not: Spark'ı `docker restart spark` ile yeniden başlatmak kaldığı yerden devam eder. Container'ı yeniden
**oluşturmak** (`up -d` ayar değiştirince, `rm` sonrası) ara durumu siler ve Spark topic'i baştan okur;
bu, ClickHouse'ta tekrarlanan satırlara yol açabilir.

## Durdurma ve temizleme

Servisleri durdurup verileri korumak:

```bash
docker compose --env-file .env --env-file config/platform.env down
```

Bütün verileri de silmek (ClickHouse ve Grafana kayıtları gider, sıfırdan başlanır):

```bash
docker compose --env-file .env --env-file config/platform.env down -v
```

## Sorun giderme

- **`kafka-init` ya da `clickhouse-init` hatayla çıktı:** `docker logs data-platform-kafka-init-1`
  (veya `-clickhouse-init-1`) çıktısına bakın.
- **Compose "CLICKHOUSE_PASSWORD tanımlı olmalı" diyor:** `.env` dosyası yok ya da parola boş.
- **Port dolu hatası:** 9092, 8123, 9000 veya 3000'i kullanan programı kapatın ya da
  `config/platform.env` içindeki portu değiştirin.
- **Pano boş görünüyor:** Koşu (run_id) listesinden verisi olan bir koşu seçili olmalı. `fixed`
  koşularda karar üretilmediği için karar panelleri boştur.
- **Spark'ın durumu:** `docker logs spark` (ilk açılış, paket indirme nedeniyle 1–2 dakika sürer).

## Klasör yapısı

```
data-platform/
├── docker-compose.yml        # tüm servisler
├── .env.example              # parola şablonu (.env Git'e girmez)
├── config/
│   ├── platform.env          # topic/servis adları, portlar, bellek, pencere ayarı
│   └── producer.yml          # sahte üretici ayarı (gerçek üretici simulation/ içindedir)
├── clickhouse/init.sql       # tablolar
├── spark/indicators_job.py   # Spark işi (ölçüm, gösterge, karar akışları)
└── grafana/provisioning/     # veri kaynağı ve pano tanımları
```

`spark/indicators_job.py` içindeki akış sayısı (3) değiştirilmemelidir: `simulation/kafka_experiments.py`
Spark'ın hazır olduğunu buna bakarak anlar.
