import math
import sys
import xml.etree.ElementTree as ET

net_file, yaml_file, out_file = sys.argv[1:4]
ANA_FACTOR, YAN_FACTOR = 1.3, 0.7
MIN_GREEN, MAIN_GREEN = 8, 15
# Oncelikli yonun kisa, korumali donus fazlari (sari icermeyen, MAIN_GREEN'den kisa yesil fazlar)
# bu sureye uzatilir; eklenen sure ayni yonun ana fazlarindan dusulur, cevrim degismez.
TURN_GREEN = 20


def controlled_ids(path):
    ids, on = [], False
    for line in open(path, encoding="utf-8"):
        s = line.strip()
        if s.startswith("controlled_tls:"):
            on = True
        elif on and s.startswith("- "):
            ids.append(s[2:].strip())
        elif on and s:
            break
    return ids


def angle_diff(a, b):
    d = abs(a - b) % 180
    return min(d, 180 - d)


root = ET.parse(net_file).getroot()
tls_ids = controlled_ids(yaml_file)

shapes = {}
for lane in root.iter("lane"):
    shapes[lane.get("id")] = [tuple(map(float, p.split(",")[:2])) for p in lane.get("shape").split()]

junctions = {j.get("id"): (float(j.get("x")), float(j.get("y")))
             for j in root.iter("junction") if j.get("x")}

links = {}
for c in root.iter("connection"):
    if c.get("tl"):
        links.setdefault(c.get("tl"), {})[int(c.get("linkIndex"))] = c.get("from") + "_" + c.get("fromLane")

programs = {}
for t in root.iter("tlLogic"):
    if t.get("id") in tls_ids and t.get("id") not in programs:
        programs[t.get("id")] = (t.get("offset", "0"),
                                 [(float(p.get("duration")), p.get("state")) for p in t.findall("phase")])


def centroid(tid):
    toks = set(tid.split("_"))
    pts = [xy for jid, xy in junctions.items() if jid == tid or jid in toks]
    if not pts:
        sys.exit(f"Kavsak koordinati bulunamadi: {tid}")
    return (sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts))


cs = sorted(centroid(t) for t in tls_ids)
(x1, y1), (x2, y2) = cs[0], cs[-1]
axis = math.degrees(math.atan2(y2 - y1, x2 - x1)) % 180
print(f"Ana eksen acisi: {axis:.0f} derece")


def bearing(lane_id):
    (ax, ay), (bx, by) = shapes[lane_id][-2], shapes[lane_id][-1]
    return math.degrees(math.atan2(by - ay, bx - ax)) % 180


def phase_class(state, linkmap):
    greens = [i for i, ch in enumerate(state) if ch in "Gg"]
    if not greens:
        return None
    ana = sum(1 for i in greens if i in linkmap and angle_diff(bearing(linkmap[i]), axis) < 35)
    return "ana" if ana / len(greens) >= 0.5 else "yan"


with open(out_file, "w", encoding="utf-8") as f:
    f.write("<additional>\n")
    for tid in tls_ids:
        offset, phases = programs[tid]
        print(f"\n{tid}")
        for name, fa, fy in (("ana_oncelikli", ANA_FACTOR, YAN_FACTOR), ("yan_oncelikli", YAN_FACTOR, ANA_FACTOR), ("normal", 1.0, 1.0)):
            f.write(f'  <tlLogic id="{tid}" type="static" programID="{name}" offset="{offset}">\n')
            favored = {"ana_oncelikli": "ana", "yan_oncelikli": "yan"}.get(name)
            classes = [phase_class(state, links[tid]) for _, state in phases]
            durs = []
            for (dur, state), cls in zip(phases, classes):
                new = dur
                if cls and dur >= MAIN_GREEN:
                    new = max(MIN_GREEN, round(dur * (fa if cls == "ana" else fy)))
                durs.append(new)
            if favored:
                turns = [i for i, ((dur, state), cls) in enumerate(zip(phases, classes))
                         if cls == favored and dur < MAIN_GREEN and "y" not in state.lower()]
                mains = [i for i, ((dur, _), cls) in enumerate(zip(phases, classes))
                         if cls == favored and dur >= MAIN_GREEN]
                extra = sum(max(0, TURN_GREEN - durs[i]) for i in turns)
                room = sum(durs[i] - MIN_GREEN for i in mains)
                if turns and mains and extra:
                    extra = min(extra, room)
                    give = extra
                    for i in turns:
                        add = min(TURN_GREEN - durs[i], give)
                        durs[i] += add
                        give -= add
                    take = extra
                    for k, i in enumerate(mains):
                        cut = take if k == len(mains) - 1 else round(extra * (durs[i] - MIN_GREEN) / room)
                        cut = min(cut, durs[i] - MIN_GREEN)
                        durs[i] -= cut
                        take -= cut
            total = 0
            for i, ((dur, state), cls, new) in enumerate(zip(phases, classes, durs)):
                total += new
                f.write(f'    <phase duration="{new:g}" state="{state}"/>\n')
                if name == "normal":
                    print(f"  faz {i}: {dur:g} sn, {cls or 'sari/kirmizi'}")
                elif new != dur:
                    print(f"  {name} faz {i}: {dur:g} -> {new:g} sn")
            f.write("  </tlLogic>\n")
            print(f"  {name}: cevrim {total:g} sn")
    f.write("</additional>\n")
