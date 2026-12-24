# S2: Sola Donus Fazi ve Yon Salinimi Duzeltmesi (21 Aralik)

## Bulgu
- S2'deki talep artisi (`surge_ana`, 900-1800 sn, 450 arac/sa) 1. kavsaga
  (`cluster_1040766432_4834255427_4834550056_4834550057`) yan yoldan (`672324862`, aci 147 derece,
  ana eksen 40 derece) girip sola donuyor (`672324862_1 -> 491330757#0`, link 17).
  Akisin adi "ana" olsa da bu kavsakta yan yaklasimi yukler.
- Bu sola donus yalnizca korumali donus fazinda (faz 4) yesil aliyor: 90 sn'lik devrin 6 sn'si.
  `gen_tls_programs.py` sadece 15 sn'den uzun fazlari olceklendigi icin bu faz hicbir planda uzamiyordu.
- Sonuc: kuyruk (~35 arac + ~50 giris bekleyen) hic erimiyor, kavsak surekli "yuksek" kaliyor ve
  karar servisi tek bir pencerede yon degisince `yan_oncelikli` <-> `ana_oncelikli` arasinda
  saatte 9-13 kez gidip geliyordu. Adaptif kontrol S2'de iyilesme saglamiyordu (bekleme -0.7%).

## Duzeltme
1. `sim/gen_tls_programs.py`: oncelik planlarinda, oncelikli yonun kisa korumali donus fazlari
   (sari icermeyen, 15 sn'den kisa yesil fazlar) `TURN_GREEN = 20` sn'ye uzatilir; eklenen sure ayni
   yonun ana fazindan dusulur, cevrim 90 sn kalir. `normal` planlar degismez (sabit zamanli sonuclar ayni).
   Yalnizca 1. kavsagin `yan_oncelikli` plani degisti: faz 2 43 -> 29 sn, faz 4 6 -> 20 sn.
2. `controller/decision.py`: bir oncelik planindayken ana <-> yan gecisi, yon
   `direction_consecutive_windows` (config/thresholds.yaml, 4 pencere = 1 dk) ardisik pencere
   ayni kalirsa yapilir. Normal'den ilk gecis ve normale donus kurallari degismedi.

## Etki (3 tohum ortalamasi, sabit -> adaptif, pozitif = adaptif daha iyi)
Kapali cevrim bellek ici Kafka ile, hiz carpani olmadan kosuldu (Spark/karar gecikmesi yok).

| Senaryo | Bekleme | Seyahat | Ort. kuyruk | Throughput | Plan degisimi/kosu |
| --- | --- | --- | --- | --- | --- |
| S1 | 0% | 0% | 0% | 0% | 0 |
| S2 (duzeltme oncesi) | -0.7% | -0.2% | -0.4% | +0.2% | 9-13 (salinim) |
| S2 (duzeltme sonrasi) | +55.5% | +28.5% | +36.9% | +6.0% | 2 (yan_oncelikli, sonra normal) |
| S3 | +11.7% | +5.0% | +11.1% | 0% | 4-8 (ana_oncelikli <-> normal) |

Gercek veri hattiyla (Spark + 5x hiz) yapilacak kosularda kararlar birkac saniye gec uygulanacagi
icin sayilar biraz farkli cikabilir; resmi sonuclar o kosulardan alinmalidir.
