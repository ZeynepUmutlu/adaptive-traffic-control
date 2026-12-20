-- Test verisi gonderildikten sonra http://localhost:8123/play adresinde calistirin.
-- Beklenen: ham_olcumler 900, metrikler 60, kararlar 2, gecikme 2 satir.
SELECT 'ham_olcumler' AS tablo, count() AS satir FROM trafik.ham_olcumler WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'metrikler', count() FROM trafik.metrikler FINAL WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'kararlar', count() FROM trafik.kararlar WHERE run_id = 'TEST_S2_fixed_s11'
UNION ALL SELECT 'gecikme', count() FROM trafik.gecikme WHERE run_id = 'TEST_S2_fixed_s11';
