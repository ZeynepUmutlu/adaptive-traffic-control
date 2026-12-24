"""Rapor tablolari: python experiments/make_tables.py > docs/sonuc_tablolari.md"""
import csv

with open("experiments/results/summary.csv", encoding="utf-8") as f:
    summ = list(csv.DictReader(f))
with open("experiments/results/degisim.csv", encoding="utf-8") as f:
    chg = list(csv.DictReader(f))

print("## Ortalama sonuclar (3 seed, ortalama +- std)\n")
print("| Senaryo | Kontrol | Metrik | Ortalama | Std |")
print("| --- | --- | --- | --- | --- |")
for r in summ:
    print(f"| {r['senaryo']} | {r['mod']} | {r['metrik']} | {float(r['ortalama']):.2f} | {float(r['std']):.2f} |")
print("\n## Sabit zamanliya gore degisim (pozitif = adaptif daha iyi)\n")
print("| Senaryo | Metrik | Sabit | Adaptif | Iyilesme (%) |")
print("| --- | --- | --- | --- | --- |")
for r in chg:
    print(f"| {r['senaryo']} | {r['metrik']} | {float(r['sabit']):.2f} | {float(r['adaptif']):.2f} | {float(r['iyilesme_yuzde']):+.1f} |")
