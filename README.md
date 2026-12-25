# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Adapazarı'nda (Sakarya) Milli Egemenlik Caddesi üzerindeki gerçek bir kentsel yol ağında (OpenStreetMap → SUMO)
çalışan, trafik durumunu gerçek zamanlı veri akışıyla izleyen ve yoğunluk eşikleri aşıldığında sinyal planını
**eşik tabanlı** (ML/RL kullanmayan) olarak seçen prototip sistem. Sabit zamanlı kontrol ile eşik tabanlı
adaptif kontrol aynı ağ, tohumlar ve süreyle karşılaştırılır.

## Mimari

~~~
SUMO + TraCI (sim-runner) ──▶ Kafka: trafik-ham
Kafka: trafik-ham ──▶ Spark Structured Streaming (15 sn pencere) ──▶ Kafka: trafik-metrikleri
Kafka: trafik-metrikleri ──▶ Karar servisi (controller) ──▶ Kafka: sinyal-komutlari
Kafka: sinyal-komutlari ──▶ sim-runner (TraCI setProgram) ──▶ SUMO ──▶ Kafka: uygulanan-komutlar
Kafka (trafik-ham, trafik-metrikleri, sinyal-komutlari, uygulanan-komutlar) ──▶ ClickHouse ──▶ Grafana
~~~

- Kontrol kararları Spark içinde verilmez: analiz (Spark) ve kontrol (karar servisi) ayrı servislerdir.
- Komut, karar servisinden Kafka üzerinden `sim-runner` içindeki actuator bileşenine gider ve TraCI ile uygulanır.
- Her mesaj zaman damgası taşır: `t0` üretim, `t1` Spark penceresi, `t2` karar, `t3` SUMO'da uygulama → uçtan uca gecikme = `t3 - t0`.
- Rapor ve belgeler: [`docs/rapor.pdf`](docs/rapor.pdf) · Mimari çizimi: [`docs/img/mimari.png`](docs/img/mimari.png)

## Gereksinimler

- Docker Desktop (Docker Compose dahil)
- Git
- Python 3.10+ ve SUMO 1.29 (`SUMO_HOME` tanımlı): yalnızca deneyleri ve testleri ana makineden çalıştırmak için

## Kurulum ve çalıştırma

~~~bash
git clone https://github.com/ZeynepUmutlu/adaptive-traffic-control.git
cd adaptive-traffic-control

# Ayar dosyasını oluşturun (Windows PowerShell: Copy-Item .env.example .env)
cp .env.example .env

# Tüm servisleri başlatın (Kafka, Spark, controller, ClickHouse, Grafana)
docker compose up -d --build

# Durum kontrolü (kafka-init: Exited (0), diğerleri healthy / Up)
docker compose ps
~~~

Grafana: http://localhost:3000 (varsayılan kullanıcı/şifre `admin` / `admin`, yalnızca yerel demo için).
Zaman aralığı "Last 15 minutes", yenileme 5 sn olarak ayarlanırsa panel canlı izlenir.

Ana makineden tek bir koşu için önce konteynerdeki `sim-runner` durdurulur:

~~~bash
docker compose stop sim-runner
pip install -r producer/requirements.txt
python producer/sim_runner.py --scenario S2 --seed 11 --mode adaptive --duration 1800
~~~

Durdurmak için: `docker compose down` (veriler korunur). Hacimlerle birlikte sıfırlamak için: `docker compose down -v`

## Servisler ve portlar

| Servis | Görev | Erişim / Not |
|---|---|---|
| `kafka` | Olay akışı | `localhost:9092` |
| `kafka-init` | Topic'leri oluşturup kapanan tek seferlik servis | `Exited (0)` beklenir |
| `spark` | `trafik-ham` verisini kavşak başına 15 sn'lik pencerelerde işler | Spark akış işi |
| `controller` | Metriklere eşik kurallarını uygular, `sinyal-komutlari` üretir | — |
| `clickhouse` | Ölçümleri, metrikleri, kararları ve gecikmeleri saklar | HTTP `localhost:8123` |
| `grafana` | Gerçek zamanlı panel | http://localhost:3000 |
| `sim-runner` | SUMO simülasyonunu çalıştırır, ölçümleri yazar, komutları uygular | — |

## Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `trafik-ham` | `sim-runner` | `spark`, `clickhouse` | Her dedektör için ham ölçüm (`t0`, `seq`) |
| `trafik-metrikleri` | `spark` | `controller`, `clickhouse` | Pencere bazlı kavşak göstergeleri ve yoğunluk düzeyi (`t1`) |
| `sinyal-komutlari` | `controller` | `sim-runner`, `clickhouse` | Sinyal planı değiştirme komutları (`t2`) |
| `uygulanan-komutlar` | `sim-runner` | `clickhouse` | SUMO'da uygulanan komutlar (`t3`) |

## Ayarlar

| Dosya | İçerik |
|---|---|
| `.env` | Ortam değişkenleri ve bağlantı ayarları |
| `config/topics.yaml` | Topic adları |
| `config/network.yaml` | Ağ dosyaları, kavşaklar ve dedektörler |
| `config/thresholds.yaml` | Eşik değerleri, pencere, ardışık pencere sayısı (`N=3`), hysteresis, minimum kontrol aralığı |
| `config/experiment.yaml` | Deney senaryoları, tohumlar (11, 22, 33) ve süre |

**Karar kuralları:** Eşik ve ardışık pencere (`N=3`) koşulları sağlandığında `normal` / `ana_oncelikli` /
`yan_oncelikli` planları seçilir; hysteresis ve minimum kontrol aralığı (90 sn) salınımı önler.

## Simülasyon ve senaryolar

**Çalışma alanı:** Adapazarı (Sakarya), Milli Egemenlik Caddesi üzerinde 3 kavşaklı kentsel yol ağı (7, 6 ve 6 dedektör).

| Senaryo | Açıklama |
|---|---|
| `S1` | Normal trafik (baseline) |
| `S2` | 1. kavşakta yan yoldan sola dönüş talebi artışı |
| `S3` | Yan yoldan yüksek katılım |

Modlar: `fixed` (sabit zamanlı), `adaptive` (eşik tabanlı). Tohumlar: `11`, `22`, `33`.

### İkinci ağla çalıştırma (modülerlik)

Sistem, `CONFIG_DIR` ortam değişkeniyle farklı bir yapılandırma klasörüne yönlendirilebilir. Örnek olarak
`netgenerate` ile üretilmiş 3×1 ızgara ağı (`config/grid/`, `sim/grid/`) repoda bulunur:

~~~bash
CONFIG_DIR=config/grid python producer/sim_runner.py --scenario S1 --seed 11 --mode fixed --dry-run --duration 1200
~~~

*(Sınırlılık: Tek sıralı ızgara ağında yan yol yaklaşımı bulunmadığından bu test kontrol kalitesini değil,
yapılandırma bağımsızlığını doğrular.)*

## Deneyler, sonuçlar ve testler

**1. Deney matrisi** (3 senaryo × 2 kontrol × 3 tohum = 18 koşu):

~~~bash
python experiments/run_all.py fixed
python experiments/run_all.py adaptive
python experiments/analyze.py
python experiments/plots.py
~~~

Çıktılar `experiments/results/` altına yazılır (`runs.csv`, `summary.csv`, `degisim.csv`, grafikler; `analyze.py`
ara koşu çıktıları için yerel `out/` klasörünü de kullanabilir). Rapor tabloları `docs/sonuc_tablolari.md` içindedir.

**2. Sonuç özeti (3 tohum ortalaması):**

| Senaryo | Bekleme süresi (sn) sabit → adaptif | Değişim | Kuyruk ort. (araç) sabit → adaptif | Değişim |
| --- | --- | --- | --- | --- |
| `S1` normal | 20,61 → 20,61 | %0,0 | 0,94 → 0,94 | %0,0 |
| `S2` sola dönüş artışı | 93,45 → 41,47 | %55,6 iyileşme | 2,68 → 1,68 | %37,2 iyileşme |
| `S3` yan yol katılımı | 57,40 → 50,69 | %11,7 iyileşme | 1,59 → 1,42 | %11,1 iyileşme |

Uçtan uca gecikme (`t3 - t0`): Grafana'daki tek komutluk örnekte 1,60 sn (Spark 1,45 sn, karar 14 ms,
uygulama 132 ms); 24 komutluk kayıtta (`gecikme_kayitlari.csv`) ortalama 1,74 sn, p95 2,76 sn, maks. 3,58 sn.

**3. Birim testleri** (karar mantığı; Docker gerekmez):

~~~bash
pip install -r controller/requirements.txt
python -m unittest discover -s controller -v
~~~

## Hızlı doğrulama

~~~bash
docker compose exec clickhouse clickhouse-client -q "SELECT count() FROM trafik.ham_olcumler"
docker compose exec clickhouse clickhouse-client -q "SELECT count() FROM trafik.metrikler"
~~~

## Ekran görüntüleri

Grafana paneli (3 kavşağın anlık durumu, seçili plan, kuyruk ve bekleme, kontrol değişiklikleri, gecikme):

![Kavşaklar](docs/img/grafana_kavsaklar.png)
![Kontrol değişiklikleri](docs/img/grafana_zaman_cizelgesi.png)
![Gecikme](docs/img/grafana_gecikme.png)

## Klasör yapısı

~~~
sim/            OSM ağı, senaryolar, sinyal planları (grid/: ikinci ağ)
producer/       TraCI → Kafka sim runner (komut uygulama dahil)
spark/          Spark Structured Streaming işi
controller/     Eşik tabanlı karar servisi ve birim testleri
clickhouse/     Tablo şemaları ve görünümler
grafana/        Dashboard tanımları
config/         topics.yaml, network.yaml, thresholds.yaml, experiment.yaml (grid/: ikinci ağ)
experiments/    Deney koşturucu, analiz betikleri ve sonuçlar
docs/           Rapor (rapor.pdf), sonuç tabloları ve görseller (img/)
~~~

## Sorun giderme

- `docker: command not found` ya da `cannot connect to the docker API`: Docker Desktop'ı açın ("Engine running" yazana kadar bekleyin).
- `spark` servisi sürekli `Restarting` durumunda ve günlükte `Incomplete log file` ya da `checkpoints` hatası var: `docker compose rm -sf spark` ardından `docker compose up -d` (gerekirse `docker compose down -v`).
- `kafka-init` hata verirse betik dosyalarının satır sonları LF olmalıdır (`.gitattributes`).
- Git Bash'te `docker exec` yol hatası: komutun başına `MSYS_NO_PATHCONV=1` ekleyin.
- Portlar (9092, 8123, 3000) başka bir programca kullanılıyorsa o programı kapatın.

## Kullanılan teknolojiler

| Bileşen | Kullanım / Not | Lisans |
|---|---|---|
| OpenStreetMap (Overpass API) | Milli Egemenlik Caddesi yol geometrisi | ODbL |
| SUMO / TraCI | Mikroskobik trafik simülasyonu (1.29) | EPL-2.0 |
| Apache Kafka | Gerçek zamanlı veri akışı | Apache-2.0 |
| Apache Spark (Structured Streaming) | 15 sn pencereli akış analizi | Apache-2.0 |
| ClickHouse | Analitik / zaman serisi depolama | Apache-2.0 |
| Grafana | Gerçek zamanlı panel | AGPL-3.0 |
| Docker / Docker Compose | Servis orkestrasyonu | Apache-2.0 |
| `kafka-python`, `PyYAML`, `matplotlib` | İstemciler, yapılandırma ve grafikler | Apache-2.0 / MIT / PSF |

