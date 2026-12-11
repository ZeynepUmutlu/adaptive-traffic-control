# Ortak Sozlesme Taslagi (Guncellemeye Acik)

Kavsak ID'leri config/network.yaml icinde tanimlidir.

## 1. Kafka Topic'leri
- `trafik-ham` (Yazan: sim runner producer | Okuyan: Spark | Key: `kavsak_id`)
- `trafik-metrikleri` (Yazan: Spark | Okuyan: karar servisi | Key: `kavsak_id`)
- `sinyal-komutlari` (Yazan: karar servisi | Okuyan: sim runner actuator | Key: `kavsak_id`)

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
