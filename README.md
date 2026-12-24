# adaptive-traffic-signal-control

Yazlab-2 Projesi: Gercek Zamanli Buyuk Veri Tabanli Adaptif Trafik Sinyal Kontrol Sistemi.

SUMO ile benzetilen gercek bir yol aginda (Izmit, 3 isikli kavsak) trafik olcumleri Kafka'ya akar, Spark ile
30 sn'lik pencerelerde islenir, ClickHouse'ta saklanir, Grafana'da gosterilir. Esik tabanli karar servisi sinyal
planini TraCI ile degistirir. Makine ogrenmesi kullanilmaz.

```
SUMO (TraCI) -> Kafka -> Spark Structured Streaming -> ClickHouse -> Grafana
                              |
                              +-> gostergeler -> karar servisi -> TraCI (sinyal plani)
```

## Gereksinimler

- Docker ve Docker Compose v2, yaklasik 7 GB bos RAM
- Bos portlar: 9092, 8123, 9000, 3000
- Ilk calistirmada internet (imajlar ve paketler indirilir)

## Calistirma (tek komut)

Komutlar depo kokunde calistirilir. Once parola dosyasini olusturun ve icindeki `CHANGE_ME` degerlerini degistirin
(bosluk, `$` ve `#` kullanmayin):

```
cp data-platform/.env.example data-platform/.env
```

Butun sistemi baslatin (Kafka, ClickHouse, Spark, Grafana, simulasyon ve karar servisi):

```
docker compose --env-file data-platform/.env --env-file data-platform/config/platform.env -f data-platform/docker-compose.yml -f simulation/docker-compose.sim.yml up -d --build
```

Simulasyon Spark hazir olunca kendiliginden baslar; varsayilan kosu `yogun_1`, adaptif, tekrar 1'dir
(yaklasik 11 dakika). Baska bir kosu icin komuttan once `SCENARIO` (`normal`, `yogun_1`, `yogun_2`), `MODE`
(`fixed`, `adaptive`) ve `REPEAT` ortam degiskenlerini verin. Ilerlemeyi izlemek icin:

```
docker logs -f simulation
```

Pano: <http://localhost:3000> (kullanici ve parola `data-platform/.env` icinde), "Trafik sinyal kontrolu".

## Durdurma ve yeni kosu

Yeni bir kosudan once sistemi mutlaka kapatin; Spark'in watermark'i onceki kosunun saatinde kaldigi icin
kapatmadan baslatilan ikinci kosuda gosterge uretilmez:

```
docker compose --env-file data-platform/.env --env-file data-platform/config/platform.env -f data-platform/docker-compose.yml -f simulation/docker-compose.sim.yml down
```

`down` komutu ClickHouse kayitlarini korur; `down -v` hepsini siler.

## Deneylerin tamami ve sonuclar

18 kosu (3 senaryo x sabit/adaptif x 3 tekrar), SUMO ve Python'un bilgisayarda kurulu olmasini gerektirir.
Kurulum ve komutlar: [simulation/README.md](simulation/README.md).

## Klasorler

| Klasor | Icerik |
|---|---|
| [simulation/](simulation/README.md) | Harita, senaryolar, TraCI, karar servisi, deneyler, sonuclar |
| [data-platform/](data-platform/README.md) | Kafka, Spark, ClickHouse, Grafana |
| [contracts/](contracts/messages.md) | Mesaj formatlari |
| [docs/](docs/rapor.md) | Rapor |

Harita verisi: (c) OpenStreetMap contributors (ODbL).
