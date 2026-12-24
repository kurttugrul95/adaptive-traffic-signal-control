# CLAUDE.md — Proje kuralları ve bağlamı

Bu dosya, bu depoda çalışan her Claude oturumunun ilk okuması gereken ortak kuraldır.

## 0. Oturum başında yapılacak

Çalışmaya başlamadan önce kullanıcıya **hangi geliştirici olduğunu sor** (Developer A mı, Developer B mi). Cevaba göre aşağıdaki sahiplik kurallarını uygula. Cevap gelmeden dosya değiştirme.

## 1. Proje nedir?

"Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi" (üniversite dersi projesi, iki kişilik ekip).

SUMO ile simüle edilen gerçek bir yol ağında (OpenStreetMap'ten alınan, en az 3 bağlantılı sinyalli kavşak) trafik ölçümleri Apache Kafka'ya akar, Spark Structured Streaming ile pencereler halinde işlenir, ClickHouse'ta saklanır, Grafana'da canlı gösterilir. Eşik tabanlı bir karar servisi, hesaplanan göstergelere göre SUMO'daki sinyal planını değiştirir (TraCI ile). Makine öğrenmesi **kullanılmaz**.

Akış:
`SUMO (TraCI) → Kafka producer → Kafka → Spark Streaming → ClickHouse / Grafana`
`Spark göstergeleri → Karar servisi → TraCI ile sinyal planı değişimi`

Teslim: **25 Aralık 2026, 17.00**. Sunum: 28 Aralık 2026 – 8 Ocak 2027 arası.

### Dokümanın zorunlu şartları (özet)

- Servis tabanlı mimari; servis adları, topic adları ve yapılandırma parametreleri kod içine gömülmez (ayar dosyası).
- Tüm servisler Docker Compose ile tek komutla başlatılabilmeli; sistem başka bilgisayarda yeniden çalışmalı.
- Kontrol kararları simülasyon içinde değil, ayrı analiz/kontrol katmanında verilir.
- Spark pencereleri: kuyruk uzunluğu, ortalama bekleme süresi, ortalama hız, doluluk. Her kavşak için düşük/orta/yüksek yoğunluk; yüksek yoğunluk belirli sayıda ardışık pencerede sürerse önceden tanımlı plana geç. **Histerezis** ve **minimum kontrol aralığı** uygulanır.
- Senaryolar: 1 normal + 2 yoğun/bozulmuş. Her senaryo hem sabit süreli hem adaptif çalıştırılır, aynı rota dosyası, süre ve başlangıç koşullarıyla; her biri en az 3 tekrar.
- Dashboard: en az 3 kavşağın anlık durumu, seçili plan, kuyruk/bekleme göstergeleri, kontrol değişikliklerinin zaman çizelgesi. Uçtan uca gecikme kayıt altına alınır.
- Metrikler: bekleme süresi, kuyruk uzunluğu, seyahat süresi, throughput, ortalama hız, duruş sayısı; uçtan uca gecikme, işlenen kayıt/saniye; sabit ve adaptif arasındaki yüzde değişim.
- Rapor: akademik biçim; ekran görüntüsü tek başına yetmez, tablo ve grafik olmalı. README çalıştırma adımlarını içerir.

## 2. Klasör sahipliği

| Klasör | Sahibi |
|---|---|
| `simulation/` | **Developer A** (harita, senaryolar, TraCI, karar servisi, deneyler) |
| `data-platform/` | **Developer B** (Docker Compose, Kafka, Spark, ClickHouse, Grafana) |
| `contracts/` | Ortak. Değişiklik için PR ve **diğer tarafın onayı** şart. |
| `docs/`, `README.md`, `CLAUDE.md`, `.gitignore`, `.gitattributes` | Ortak. Kullanıcı açıkça isterse, önce ne değişeceğini söyleyip onay alarak düzenle. |

**Kural:** Yalnızca oturumdaki geliştiricinin klasöründe dosya oluştur, düzenle, sil veya taşı. Diğerinin klasörünü okuyabilirsin, değiştiremezsin. Başka bir klasörde değişiklik gerekiyorsa değiştirme, kullanıcıya söyle ki arkadaşıyla konuşsun.

Mesaj formatları `contracts/messages.md` dosyasındadır; alan adlarını ve topic adlarını oradan al, kendi kafandan uydurma.

## 3. Git kuralları

- Her geliştirici **kendi dalında** çalışır: `a/<konu>` veya `b/<konu>`. `main`'e doğrudan commit atılmaz; değişiklikler Pull Request ile girer, diğeri inceler.
- PR'lar **"Create a merge commit"** ile birleştirilir. **Squash kullanılmaz** (commit sayısı puanlamaya girer).
- Git komutlarını (commit, push, pull, merge, rebase, reset) **yalnızca kullanıcı istediğinde** çalıştır. Force push yapma, geçmişi silme.
- Commit atmadan önce `git status` göster; kendi klasörü dışında dosya varsa uyar.
- Commit'ler küçük, sık ve anlamlı mesajlı olsun (günde birkaç küçük commit). Doküman, ekip üyesi sayısına orantılı commit bekliyor.
- Gizli bilgi (anahtar, parola) koda yazılmaz. `.env` Git'e eklenmez; örnek için `.env.example` kullanılır.
- **README ve proje dosyalarına isim, soyisim veya öğrenci numarası yazma.**
- Büyük SUMO çıktıları ve Docker veri klasörleri Git'e eklenmez.
- Klasör ve dosya adları küçük harfli olsun (Windows büyük/küçük harf ayırmaz, Linux ayırır).

## 4. Çalışma ortamı

- **Developer A:** Windows 11, 16 GB RAM, Git Bash, Python 3.12, SUMO, Docker Desktop (WSL2). Depo: `D:\projeler\adaptive-traffic-signal-control`.
- **Developer B:** Pop!_OS (Ubuntu tabanlı), 16 GB RAM, Python 3.12, Docker Engine. Depo: `~/projeler/adaptive-traffic-signal-control`.
- Python bağımlılıkları her klasörde ayrı **sanal ortam** (venv) içinde kurulur.
- Docker bellek sınırı dikkat ister (16 GB): servisleri ihtiyaca göre başlat, Spark'a bellek sınırı koy.

## 5. Çalışma tarzı (kullanıcılar başlangıç seviyesinde)

- Teknik terimleri ilk kullandığında kısaca açıkla.
- Küçük adımlarla ilerle. Her adımdan sonra dur ve onay bekle. Bir seferde çok şey yapma.
- Emin olmadığın bir şeyi varsayma, sor.
- Komut verirken her komutu ayrı blokta ver ve ne yaptığını söyle.
- Türkçe yaz; kod, değişken ve dosya adları İngilizce olabilir.

## 6. Proje fazları ve takvim

| Faz | İçerik | Hedef |
|---|---|---|
| 1 | Zemin: kurulumlar, depo | Bitti |
| 2 | Klasör düzeni, mesaj sözleşmesi, CLAUDE.md | 18–24 Kasım |
| 3 | Paralel temel: A harita + SUMO + TraCI ölçüm; B Docker Compose + sahte veri üretici | 25 Kasım – 8 Aralık |
| 4 | İlk birleştirme: SUMO → Kafka → Spark → ClickHouse → Grafana | en geç 8 Aralık |
| 5 | Kontrol döngüsü ve senaryolar | 9–15 Aralık |
| 6 | 18+ koşu, gecikme ölçümü, karşılaştırma, rapor, README, temiz bilgisayar testi | 16–22 Aralık |
| Pay | Temizlik ve teslim, yeni iş eklenmez | 23–25 Aralık |

Zaman yetmezse öncelik: dokümanın zorunlu şartları. Ek senaryolar ve süslü dashboard sonra gelir.

## 7. Güncel durum

(Her faz bittiğinde bu bölümü güncelleyin.)

- Harita, senaryolar, veri platformu, karar servisi, 18 koşu ve rapor hazır (24 Aralık 2026).
- Sıradaki iş: PR'ların `main`'e birleştirilmesi, son kontrol ve teslim. Yeni özellik eklenmez.
