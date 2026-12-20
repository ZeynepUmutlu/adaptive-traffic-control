# Ortak Sozlesme Taslagi (Guncellemeye Acik)

Kavsak ID'leri config/network.yaml icinde tanimlidir.

## 1. Kafka Topic'leri
- `trafik-ham` (Yazan: sim runner producer | Okuyan: Spark, ClickHouse | Key: `kavsak_id`)
- `trafik-metrikleri` (Yazan: Spark | Okuyan: karar servisi, ClickHouse | Key: `kavsak_id`)
- `sinyal-komutlari` (Yazan: karar servisi | Okuyan: sim runner actuator, ClickHouse | Key: `kavsak_id`)
- `uygulanan-komutlar` (Yazan: sim runner actuator | Okuyan: ClickHouse | Key: `kavsak_id`)

## 2. Zaman Damgalari
- `t0`: Producer'in mesaji urettigi an (epoch ms)
- `t1`: Spark pencere cikti ani
- `t2`: Karar servisinin karar ani
- `t3`: SUMO'da `setProgram` uygulandigi an
- Uctan uca gecikme: `t3 - t0` (pencere hesaplamalari `sim_zamani` uzerinden yapilir)

## 3. Temel Alanlar (Taslak)
- `trafik-ham`: `run_id`, `mod`, `senaryo`, `seed`, `sim_zamani`, `seq`, `t0`, kuyruk, bekleme, hiz, doluluk, arac sayisi, aktif plan
- `trafik-metrikleri`: `run_id`, pencere baslangic/bitis, ort. kuyruk, ort. bekleme, ort. hiz, doluluk, `yogunluk_duzeyi`, en yogun yon, `t0_max`, `t1`
- `sinyal-komutlari`: `run_id`, `kavsak_id`, eski plan, yeni plan, gerekce metrikleri, `t0`, `t1`, `t2`

## 4. trafik-metrikleri alanlari (karar servisinin kullandigi)
- `run_id`, `mod`, `kavsak_id`
- `pencere_bitis`: pencere bitis zamani, SIMULASYON saniyesi (sayi)
- `kuyruk_arac`, `kuyruk_m`, `ort_bekleme_s`, `ort_hiz`, `doluluk` (pencere ortalamalari)
- `yogunluk_duzeyi`: `dusuk` | `orta` | `yuksek` (Spark esikleri config/thresholds.yaml'dan okur)
- `en_yogun_yon`: `ana` | `yan` (kuyrugun daha buyuk oldugu yon)
- `t0_max`: pencerede gorulen en buyuk t0, `t1`: Spark cikti ani (epoch ms)

## 5. sinyal-komutlari alanlari
- `run_id`, `kavsak_id`, `eski_plan`, `yeni_plan`, `gerekce{}`, `t0`, `t1`, `t2`
- Plan adlari: `normal`, `ana_oncelikli`, `yan_oncelikli`

## 6. uygulanan-komutlar alanlari (actuator yazar, ClickHouse `gecikme` tablosu okur)
- `run_id`, `kavsak_id`, `sim_zamani`, `eski_plan`, `yeni_plan`, `t0`, `t1`, `t2`, `t3`
- `setProgram` uygulandiktan hemen sonra gonderilir; `commands.csv` satiriyla ayni icerik.
- ClickHouse bu mesajdan `gecikme_ms = t3 - t0` ve ara surelerini (`spark_ms`, `karar_ms`, `uygulama_ms`) hesaplar.

## 7. Baglanti adresleri
- Konteyner icinden Kafka: `kafka:19092` (`KAFKA_BOOTSTRAP_SERVERS`)
- Bilgisayardan Kafka (sim runner lokalde): `localhost:9092`
- ClickHouse: `clickhouse:9000` (native), `localhost:8123` (HTTP); veritabani `trafik`
- ClickHouse tablolari: `ham_olcumler`, `metrikler`, `kararlar`, `gecikme`, gorunum `kosular`
- Grafana: `http://localhost:3000`
