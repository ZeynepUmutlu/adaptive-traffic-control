-- Test verisi gonderildikten sonra http://localhost:8123/play adresinde calistirin.
-- Beklenen: ham_olcumler 900, metrikler 60, kararlar 2, gecikme 2 satir.
SELECT 'ham_olcumler' AS tablo, count() AS satir FROM trafik.ham_olcumler WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'metrikler', count() FROM trafik.metrikler FINAL WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'kararlar', count() FROM trafik.kararlar WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'gecikme', count() FROM trafik.gecikme WHERE run_id = 'TEST_S2_fixed_s11';

-- Spark testi: docker compose --profile test run --rm -e ONLY=raw -e RUN_ID=SPARK_TEST_1 test-data
-- Spark'in hesapladigi pencereler ornek dosyadaki (stand-in ciktisi) pencerelerle karsilastirilir.
-- Beklenen: pencere = 60, fark = 0 (son 3 pencere 30 sn bosta kaldiktan sonra gelir).
SELECT count() AS pencere,
       countIf(s.kuyruk_arac != r.kuyruk_arac OR s.ort_bekleme_s != r.ort_bekleme_s OR s.doluluk != r.doluluk
               OR s.yogunluk_duzeyi != r.yogunluk_duzeyi OR s.en_yogun_yon != r.en_yogun_yon) AS fark
FROM (SELECT * FROM trafik.metrikler FINAL WHERE run_id = 'SPARK_TEST_1') AS s
INNER JOIN (SELECT * FROM trafik.metrikler FINAL WHERE run_id = 'TEST_S2_fixed_s11') AS r
    USING (kavsak_id, pencere_bitis);
