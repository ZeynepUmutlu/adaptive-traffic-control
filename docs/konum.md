# Secilen Konum ve Kavsaklar

- **Bolge / Cadde:** Milli Egemenlik Caddesi (OpenStreetMap verisi, Overpass, 9 Aralik 2026)
- **Kontrol edilen kavsaklar:** Cadde uzerinde ardisik 3 sinyalize kavsak. SUMO TLS adlari config/network.yaml icinde tanimlidir.
- **Kontrol disi birakilan:** Ucuncu kavsaga yaklasik 80 m uzaklikta dorduncu bir sinyalize kavsak agda durmaktadir; iki modda da sabit programla calisir.
- **Kavsaklar arasi mesafe:** yaklasik 324 m ve 233 m.
- **Ag:** OSM verisi netconvert ile SUMO agina donusturuldu, netedit ile elle sadelestirildi (gereksiz sokaklar silindi, yakin isiklar birlestirildi). Son hali sim/milli_egemenlik_sade.net.xml.
- **Ag Durumu:** netcheck.py ile tek bagli bilesen (354 kenar, %100 kapsama) dogrulandi.
- **Gerekce:** Ardisik ve birbirini etkileyen sinyalize kavsaklar icermesi; sabit ve adaptif kontrolu karsilastirmaya uygun olmasi.
