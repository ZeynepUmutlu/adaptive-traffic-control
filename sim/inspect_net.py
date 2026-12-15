import math
import sys
import xml.etree.ElementTree as ET

root = ET.parse(sys.argv[1]).getroot()
edges = [e for e in root.iter("edge") if e.get("function") != "internal"]
junc = {j.get("id"): (float(j.get("x")), float(j.get("y")), j.get("type"))
        for j in root.iter("junction") if j.get("x")}
tls_pts = {k: v for k, v in junc.items() if v[2] == "traffic_light"}

has_in, has_out = set(), set()
for e in edges:
    has_out.add(e.get("from"))
    has_in.add(e.get("to"))

def nearest(x, y):
    best = min(tls_pts.items(), key=lambda kv: math.hypot(kv[1][0] - x, kv[1][1] - y))
    return best[0][:22], math.hypot(best[1][0] - x, best[1][1] - y)

rows = []
for e in edges:
    f, t = e.get("from"), e.get("to")
    lanes = e.findall("lane")
    info = f"seritler={len(lanes)} hiz={float(lanes[0].get('speed')) * 3.6:.0f}km/s isim={e.get('name', '-')}"
    if f not in {x.get("to") for x in edges}:
        x, y, _ = junc[f]
        n, d = nearest(x, y)
        rows.append((x, "GIRIS", e.get("id"), info, f"({x:.0f},{y:.0f}) en yakin isik {n} {d:.0f} m"))
    if t not in has_out:
        x, y, _ = junc[t]
        n, d = nearest(x, y)
        rows.append((x, "CIKIS", e.get("id"), info, f"({x:.0f},{y:.0f}) en yakin isik {n} {d:.0f} m"))

for r in sorted(rows):
    print(*r[1:], sep="  ")
