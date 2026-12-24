# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol ağı (OpenStreetMap, Milli Egemenlik Caddesi) üzerinde çalışan, trafik durumunu gerçek zamanlı
veri akışı üzerinden izleyip sinyal planlarını eşik tabanlı olarak seçen prototip sistem. Makine öğrenmesi veya
pekiştirmeli öğrenme kullanılmaz. Sabit zamanlı kontrolle karşılaştırılır.

## Mimari

```mermaid
flowchart LR
  SUMO["SUMO (TraCI)"] --> P["Producer"]
  P --> K1[("Kafka: trafik-ham")]
  K1 --> S["Spark Structured Streaming (15 sn pencere)"]
  S --> K2[("Kafka: trafik-metrikleri")]
  K2 --> C["Karar servisi (eşik, hysteresis)"]
  C --> K3[("Kafka: sinyal-komutlari")]
  K3 --> A["Actuator (setProgram)"]
  A --> SUMO
  A --> K4[("Kafka: uygulanan-komutlar")]
  K1 --> CH[("ClickHouse")]
  K2 --> CH
  K3 --> CH
  K4 --> CH
  CH --> G["Grafana"]
```

Kontrol kararları Spark içinde verilmez: analiz (Spark) ve kontrol (karar servisi) ayrı servislerdir. Komut, karar
servisinden Kafka üzerinden simülasyon tarafındaki actuator'a gider ve TraCI ile uygulanır.

## Servisler

| Servis | Görev |
| --- | --- |
| `kafka` | Olay akışı |
| `kafka-init` | Topic'leri oluşturur, bitince çıkar (`Exited (0)` beklenir) |
| `spark` | `trafik-ham` verisini kavşak başına 15 sn'lik pencerelerde işler, `trafik-metrikleri` üretir |
| `controller` | Metriklere eşik kurallarını uygular, `sinyal-komutlari` üretir |
| `clickhouse` | Ölçümleri, metrikleri, kararları ve gecikmeleri saklar |
| `grafana` | Gerçek zamanlı panel |
| `sim-runner` | SUMO simülasyonunu çalıştırır, ölçümleri yazar, komutları uygular |

## Gereksinimler

- Docker Desktop (Docker Compose dahil)
- Python 3.10+ ve SUMO 1.29 (`SUMO_HOME` tanımlı): yalnızca deneyleri ana makineden çalıştırmak için

## Hızlı başlangıç (tek komut)

```bash
git clone <repo-url>
cd adaptive-traffic-control
cp .env.example .env
docker compose up -d
docker compose ps
```

İlk çalıştırmada imajlar derlenir, bağlantı hızına göre uzun sürebilir. Beklenen durum: `kafka-init` `Exited (0)`,
diğer servisler `healthy` ya da `Up`.

Grafana: http://localhost:3000 (varsayılan kullanıcı adı ve şifre `admin` / `admin`, yalnızca yerel demo için).
Zaman aralığı "Last 15 minutes", yenileme 5 sn olarak ayarlanırsa panel canlı izlenir. Panelde 3 kavşağın anlık
durumu, seçili sinyal planı, kuyruk ve bekleme göstergeleri, kontrol değişikliklerinin zaman çizelgesi ve uçtan uca
gecikme görülür.

## Simülasyon koşusu

`sim-runner` servisi senaryo, kontrol modu ve tohum değerlerini `docker-compose.yml` ve `.env.example` içindeki
ortam değişkenlerinden alır. Ana makineden tek bir koşu için önce konteynerdeki `sim-runner` durdurulur:

```bash
docker compose stop sim-runner
pip install -r producer/requirements.txt
python producer/sim_runner.py --scenario S2 --seed 11 --mode adaptive --duration 1800
```

Senaryolar: `S1` normal trafik, `S2` 1. kavşakta yan yoldan sola dönüş talebi artışı, `S3` yan yoldan yüksek katılım.
Modlar: `fixed` (sabit zamanlı), `adaptive` (eşik tabanlı). Tohumlar: 11, 22, 33.

## Deney matrisi ve analiz

3 senaryo x 2 kontrol x 3 tohum = 18 koşu. Adaptif koşular için Kafka, Spark ve karar servisi çalışıyor olmalıdır.

```bash
python experiments/run_all.py fixed
python experiments/run_all.py adaptive
python experiments/analyze.py
python experiments/plots.py
```

Sonuçlar `experiments/results/` altına yazılır (`runs.csv`, `summary.csv`, `degisim.csv`, grafikler). Rapor
tabloları `docs/sonuc_tablolari.md` içindedir. Not: `analyze.py` yalnızca yerel `out/` klasöründeki koşuları
okur ve mevcut sonuç dosyalarının üzerine yazar.

## Örnek canlı doğrulama

S2, tohum 11, adaptif mod, 1800 sn koşu (hız 5x): 3 kavşak devreye alındı (7, 6 ve 6 dedektör), 5400 ölçüm
mesajı üretildi. 1. kavşakta kuyruk 8,6 araca çıkarak "yüksek" yoğunluk düzeyine ulaştı, karar servisi
t = 1043 sn'de planı `normal` -> `yan_oncelikli` olarak değiştirdi. Plan geçişinden sonra 1. kavşakta kuyruk
4,7 araca, ortalama bekleme 23,5 sn'ye indi. Diğer iki kavşak `normal` planda kaldı.

Ölçülen uçtan uca gecikme (veri üretiminden komutun SUMO'da uygulanmasına, `t3 - t0`): bu örnekte tek komut için
1,60 sn. Dağılımı: Spark penceresi 1,45 sn, karar servisi 14 ms, komutun uygulanması 132 ms. Tüm koşulardaki
gecikme dağılımı `experiments/results/gecikme_ozet.txt` dosyasındadır.

## Yapılandırma

Kodda sabit değer yoktur: `config/network.yaml` (ağ ve kavşaklar), `config/topics.yaml`, `config/thresholds.yaml`
(eşikler, pencere, ardışık pencere sayısı, hysteresis, minimum kontrol aralığı), `config/experiment.yaml`, `.env`.
Başka bir ağ için `CONFIG_DIR=config/grid` ortam değişkeni ile örnek yapılandırma klasörü seçilir.

## Klasör yapısı

`sim/` ağ, senaryolar, sinyal planları | `producer/` TraCI -> Kafka ve actuator | `controller/` karar servisi |
`spark/`, `clickhouse/`, `grafana/`, `kafka/` veri hattı | `experiments/` deney ve analiz | `docs/` rapor ve belgeler

## Veri kaynağı ve üçüncü taraf bileşenler

Yol ağı: OpenStreetMap katkıcıları (ODbL), Overpass API ile indirildi. Trafik talebi sentetik ve tohumla
tekrarlanabilir şekilde üretilmiştir. SUMO (EPL-2.0), Apache Kafka, Apache Spark, ClickHouse, Grafana, kafka-python,
PyYAML, matplotlib.

## Sorun giderme

- `docker: command not found` ya da `cannot connect to the docker API`: Docker Desktop'ı açın ("Engine running" yazana kadar bekleyin).
- `spark` servisi sürekli `Restarting` durumunda ve günlükte `Incomplete log file` ya da `checkpoints` hatası var:
  önceki çalıştırmadan kalan bozuk checkpoint vardır. Çözüm: `docker compose rm -sf spark` ardından `docker compose up -d`.
  Her şeyi sıfırlamak için `docker compose down -v`.
- `kafka-init` hata verirse betik dosyalarının satır sonları LF olmalıdır (`.gitattributes` bunu zorunlu kılar).
- Git Bash'te `docker exec` yol hatası: komutun başına `MSYS_NO_PATHCONV=1` ekleyin.
- Portlar (9092, 8123, 3000) başka bir programca kullanılıyorsa o programı kapatın.

## Ekran goruntuleri

Grafana paneli (3 kavsagin anlik durumu, secili plan, kuyruk ve bekleme, kontrol degisiklikleri, gecikme):

![Kavsaklar](docs/img/grafana_kavsaklar.png)
![Kontrol degisiklikleri](docs/img/grafana_zaman_cizelgesi.png)
![Gecikme](docs/img/grafana_gecikme.png)
