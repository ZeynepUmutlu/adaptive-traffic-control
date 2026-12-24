"""Grafana panosunu config/ dosyalarindan uretir: grafana/dashboards/adaptif-trafik.json

Kavsak kimlikleri (config/network.yaml) ve pencere suresi (config/thresholds.yaml) panoya buradan girer;
baska bir yol agina gecildiginde bu betigi yeniden calistirmak yeterlidir:
    python grafana/build_dashboard.py
Sorgular tablo adlarini veritabani onekisiz kullanir (Grafana veri kaynaginin varsayilan veritabani).
"""
import json
import os

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "grafana", "dashboards", "adaptif-trafik.json")
DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
UID = "adaptif-trafik"


def load_yaml(name):
    with open(os.path.join(ROOT, "config", name), encoding="utf-8") as f:
        return yaml.safe_load(f)


net = load_yaml("network.yaml")["network"]
TLS = net["controlled_tls"]
NAMES = [f"K{i + 1}" for i in range(len(TLS))]
WINDOW_S = load_yaml("thresholds.yaml")["thresholds"]["window_s"]
RUN = "run_id = '${run_id}'"


def sql_list(items):
    return "[" + ", ".join("'" + x + "'" for x in items) + "]"


def kname(col="kavsak_id"):
    """Uzun SUMO kimligini K1, K2, ... yapar (network.yaml sirasi)."""
    return f"transform({col}, {sql_list(TLS)}, {sql_list(NAMES)}, {col})"


def wide(expr):
    """Her kavsak icin bir sutun: anyIf(<expr>, kavsak_id = '...') AS K1, ..."""
    return ",\n  ".join(f"anyIf({expr}, kavsak_id = '{t}') AS {n}" for t, n in zip(TLS, NAMES))


def target(sql, ref="A"):
    return {"datasource": DS, "editorType": "sql", "format": 1, "queryType": "table",
            "pluginVersion": "4.0.0", "rawSql": sql.strip(), "refId": ref}


def value_map(mapping):
    """{deger: (renk, gorunen ad)} -> Grafana value mappings"""
    return [{"type": "value", "options": {k: {"color": c, "index": i, "text": t}
                                          for i, (k, (c, t)) in enumerate(mapping.items())}}]


YOGUNLUK = value_map({"dusuk": ("green", "düşük"), "orta": ("yellow", "orta"), "yuksek": ("red", "yüksek")})
PLAN = value_map({"normal": ("blue", "normal"), "ana_oncelikli": ("purple", "ana öncelikli"),
                  "yan_oncelikli": ("orange", "yan öncelikli")})

_id = [0]


def panel(kind, title, grid, sql, desc="", unit=None, mappings=None, overrides=None, options=None, custom=None,
          decimals=None):
    _id[0] += 1
    defaults = {}
    if unit:
        defaults["unit"] = unit
    if mappings:
        defaults["mappings"] = mappings
        defaults["color"] = {"mode": "thresholds"}
        defaults["thresholds"] = {"mode": "absolute", "steps": [{"color": "text", "value": None}]}
    if custom:
        defaults["custom"] = custom
    if decimals is not None:
        defaults["decimals"] = decimals
    return {"id": _id[0], "type": kind, "title": title, "description": desc, "datasource": DS,
            "gridPos": dict(zip("xywh", grid)), "targets": [target(sql)],
            "fieldConfig": {"defaults": defaults, "overrides": overrides or []}, "options": options or {}}


def row(title, y):
    _id[0] += 1
    return {"id": _id[0], "type": "row", "title": title, "collapsed": False, "panels": [],
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}}


def ts_panel(title, grid, col, unit, desc):
    sql = f"""
SELECT
  min(ts) AS time,
  {wide(col)}
FROM metrikler FINAL
WHERE {RUN}
GROUP BY pencere_bitis
ORDER BY time"""
    return panel("timeseries", title, grid, sql, desc, unit=unit,
                 custom={"drawStyle": "line", "lineWidth": 2, "fillOpacity": 8, "showPoints": "never",
                         "spanNulls": True},
                 options={"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                          "tooltip": {"mode": "multi", "sort": "none"}})


def timeline(title, grid, sql, mappings, desc):
    return panel("state-timeline", title, grid, sql, desc, mappings=mappings,
                 custom={"fillOpacity": 85, "lineWidth": 0},
                 options={"mergeValues": True, "showValue": "never", "rowHeight": 0.85, "alignValue": "left",
                          "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}})


def col_override(name, props):
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def cell_color(mode="color-background"):
    return {"id": "custom.cellOptions", "value": {"type": mode}}


def display(name):
    return {"id": "displayName", "value": name}


panels = []
y = 0

# --- Kosu listesi -------------------------------------------------------------------------------------
run_link = (f"/d/{UID}/{UID}?var-run_id=${{__data.fields.run_id}}"
            "&from=${__data.fields.bas_ms}&to=${__data.fields.bit_ms}")
panels.append(panel("table", "Koşular (satıra tıkla: o koşuyu ve zaman aralığını aç)", (0, y, 24, 5), """
SELECT
  run_id, mod, senaryo, seed,
  baslangic, bitis,
  round(sim_sure_s) AS sim_sure_s,
  kayit,
  round(kayit_per_sn, 1) AS kayit_sn,
  toString(toUnixTimestamp64Milli(toDateTime64(baslangic, 3)) - 30000) AS bas_ms,
  toString(toUnixTimestamp64Milli(toDateTime64(bitis, 3)) + 30000) AS bit_ms
FROM kosular
ORDER BY baslangic DESC
LIMIT 20""", "Son 20 koşu. run_id'ye tıklayınca pano o koşuya ve koşunun zaman aralığına geçer.",
    overrides=[
        col_override("run_id", [{"id": "links", "value": [{"title": "Bu koşuyu aç", "url": run_link}]},
                                display("Koşu")]),
        col_override("bas_ms", [{"id": "custom.hidden", "value": True}]),
        col_override("bit_ms", [{"id": "custom.hidden", "value": True}]),
        col_override("baslangic", [display("Başlangıç")]),
        col_override("bitis", [display("Bitiş")]),
        col_override("sim_sure_s", [display("Sim. süre"), {"id": "unit", "value": "suffix: s"}]),
        col_override("kayit", [display("Kayıt")]),
        col_override("kayit_sn", [display("Kayıt/sn")]),
    ], options={"showHeader": True, "cellHeight": "sm"}))
y += 5

# --- Anlik durum + gecikme ----------------------------------------------------------------------------
panels.append(row("Anlık durum", y))
y += 1
panels.append(panel("table", "Kavşakların anlık durumu", (0, y, 12, 6), f"""
SELECT
  {kname('m.kavsak_id')} AS kavsak,
  m.yogunluk, m.kuyruk, m.bekleme, m.hiz, m.doluluk,
  h.plan
FROM
(
  SELECT kavsak_id,
    argMax(yogunluk_duzeyi, pencere_bitis) AS yogunluk,
    argMax(kuyruk_arac, pencere_bitis) AS kuyruk,
    argMax(ort_bekleme_s, pencere_bitis) AS bekleme,
    argMax(ort_hiz, pencere_bitis) AS hiz,
    argMax(doluluk, pencere_bitis) AS doluluk
  FROM metrikler FINAL
  WHERE {RUN}
  GROUP BY kavsak_id
) AS m
LEFT JOIN
(
  SELECT kavsak_id, argMax(aktif_plan, sim_zamani) AS plan
  FROM ham_olcumler
  WHERE {RUN}
  GROUP BY kavsak_id
) AS h USING (kavsak_id)
ORDER BY kavsak""", f"Son {WINDOW_S} sn'lik pencere (Spark) ve SUMO'daki aktif sinyal planı.",
    overrides=[
        col_override("kavsak", [display("Kavşak"), {"id": "custom.width", "value": 60}]),
        col_override("yogunluk", [display("Yoğunluk"), {"id": "mappings", "value": YOGUNLUK},
                                  {"id": "color", "value": {"mode": "thresholds"}}, cell_color(), {"id": "custom.width", "value": 80}]),
        col_override("kuyruk", [display("Kuyruk"), {"id": "decimals", "value": 1}]),
        col_override("bekleme", [display("Bekleme"), {"id": "unit", "value": "s"},
                                 {"id": "decimals", "value": 1}]),
        col_override("hiz", [display("Hız"), {"id": "unit", "value": "velocityms"},
                             {"id": "decimals", "value": 1}]),
        col_override("doluluk", [display("Doluluk"), {"id": "unit", "value": "percentunit"},
                                 {"id": "decimals", "value": 0}]),
        col_override("plan", [display("Aktif plan"), {"id": "mappings", "value": PLAN},
                              {"id": "color", "value": {"mode": "thresholds"}}, cell_color(), {"id": "custom.width", "value": 120}]),
    ], options={"showHeader": True, "cellHeight": "md"}, custom={"minWidth": 50}))

panels.append(panel("stat", "Uçtan uca gecikme (t3 − t0)", (12, y, 12, 6), f"""
SELECT
  count() AS komut,
  avg(gecikme_ms) / 1000 AS ortalama,
  quantile(0.95)(gecikme_ms) / 1000 AS p95,
  avg(spark_ms) / 1000 AS spark,
  avg(karar_ms) / 1000 AS karar,
  avg(uygulama_ms) / 1000 AS uygulama
FROM gecikme
WHERE {RUN}
HAVING count() > 0""", "Ölçümün üretilmesinden (t0) ışığın SUMO'da değişmesine (t3) kadar geçen süre ve payları: "
                "Spark penceresi (t1−t0), karar (t2−t1), uygulama (t3−t2). Yalnızca adaptif koşularda.",
    unit="s", decimals=2,
    overrides=[
        col_override("komut", [display("Uygulanan komut"), {"id": "unit", "value": "none"},
                               {"id": "decimals", "value": 0}]),
        col_override("ortalama", [display("Ortalama")]),
        col_override("p95", [display("p95")]),
        col_override("spark", [display("Spark payı")]),
        col_override("karar", [display("Karar payı")]),
        col_override("uygulama", [display("Uygulama payı")]),
    ], options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                "colorMode": "none", "graphMode": "none", "textMode": "value_and_name",
                "orientation": "vertical", "justifyMode": "center", "wideLayout": True,
                "text": {"titleSize": 13, "valueSize": 26}}))
y += 6

# --- Plan ve yogunluk zaman cizelgeleri ------------------------------------------------------------------
panels.append(row("Sinyal planı ve kontrol değişiklikleri", y))
y += 1
panels.append(timeline("Aktif sinyal planı (SUMO)", (0, y, 24, 6), f"""
SELECT
  min(ts) AS time,
  {wide('aktif_plan')}
FROM ham_olcumler
WHERE {RUN}
GROUP BY sim_zamani
ORDER BY time""", PLAN, "Her kavşakta o anda çalışan sinyal planı; renk değişimleri kontrol değişiklikleridir."))
y += 6
panels.append(timeline(f"Yoğunluk düzeyi ({WINDOW_S} sn pencere)", (0, y, 24, 6), f"""
SELECT
  min(ts) AS time,
  {wide('yogunluk_duzeyi')}
FROM metrikler FINAL
WHERE {RUN}
GROUP BY pencere_bitis
ORDER BY time""", YOGUNLUK, "Spark'ın her pencere için ürettiği yoğunluk düzeyi (config/thresholds.yaml eşikleri)."))
y += 6
panels.append(panel("table", "Plan değişiklikleri (karar servisi)", (0, y, 24, 6), f"""
SELECT
  k.ts AS zaman,
  {kname('k.kavsak_id')} AS kavsak,
  k.eski_plan, k.yeni_plan,
  JSONExtractString(k.gerekce, 'yogunluk_duzeyi') AS yogunluk,
  JSONExtractString(k.gerekce, 'en_yogun_yon') AS yon,
  JSONExtractFloat(k.gerekce, 'doluluk') AS doluluk,
  g.sim_zamani AS sim_zamani,
  g.gecikme_ms AS gecikme_ms
FROM kararlar AS k
LEFT JOIN
(
  SELECT kavsak_id, t2, sim_zamani, gecikme_ms FROM gecikme WHERE {RUN}
) AS g ON k.kavsak_id = g.kavsak_id AND k.t2 = g.t2
WHERE k.{RUN}
ORDER BY zaman""", "Her plan değişikliği, gerekçesi ve uçtan uca gecikmesi.",
    overrides=[
        col_override("zaman", [display("Zaman")]),
        col_override("kavsak", [display("Kavşak")]),
        col_override("eski_plan", [display("Eski plan"), {"id": "mappings", "value": PLAN},
                                   {"id": "color", "value": {"mode": "thresholds"}}, cell_color("color-text")]),
        col_override("yeni_plan", [display("Yeni plan"), {"id": "mappings", "value": PLAN},
                                   {"id": "color", "value": {"mode": "thresholds"}}, cell_color("color-background")]),
        col_override("yogunluk", [display("Yoğunluk"), {"id": "mappings", "value": YOGUNLUK}]),
        col_override("yon", [display("En yoğun yön")]),
        col_override("doluluk", [display("Doluluk"), {"id": "unit", "value": "percentunit"},
                                 {"id": "decimals", "value": 0}]),
        col_override("sim_zamani", [display("Sim. zamanı"), {"id": "unit", "value": "suffix: s"},
                                    {"id": "decimals", "value": 0}]),
        col_override("gecikme_ms", [display("Gecikme"), {"id": "unit", "value": "ms"}]),
    ], options={"showHeader": True, "cellHeight": "sm"}))
y += 6

# --- Trafik gostergeleri -------------------------------------------------------------------------------
panels.append(row("Trafik göstergeleri (Spark pencere ortalamaları)", y))
y += 1
panels.append(ts_panel("Kuyruk (duran araç)", (0, y, 12, 8), "kuyruk_arac", "none",
                       "Dedektörlerde duran araç sayısının pencere ortalaması."))
panels.append(ts_panel("Ortalama bekleme", (12, y, 12, 8), "ort_bekleme_s", "s",
                       "Kavşağa yaklaşan araçların ortalama bekleme süresi."))
y += 8
panels.append(ts_panel("Ortalama hız", (0, y, 12, 8), "ort_hiz", "velocityms",
                       "Dedektörlerdeki araçların ortalama hızı."))
panels.append(ts_panel("Doluluk", (12, y, 12, 8), "doluluk", "percentunit",
                       "Dedektör doluluk oranı (0–1)."))
y += 8

# --- Sistem metrikleri ---------------------------------------------------------------------------------
panels.append(row("Sistem metrikleri", y))
y += 1
panels.append(panel("timeseries", "İşlenen kayıt/sn (trafik-ham)", (0, y, 12, 7), f"""
SELECT
  toStartOfInterval(ts, INTERVAL 5 SECOND) AS time,
  count() / 5 AS kayit_sn
FROM ham_olcumler
WHERE {RUN}
GROUP BY time
ORDER BY time""", "Sim runner'dan Kafka'ya gelen ve ClickHouse'a yazılan ham ölçüm sayısı (5 sn ortalaması).",
    unit="none", custom={"drawStyle": "line", "lineWidth": 2, "fillOpacity": 15, "showPoints": "never"},
    overrides=[col_override("kayit_sn", [display("kayıt/sn")])],
    options={"legend": {"showLegend": False}, "tooltip": {"mode": "single"}}))
panels.append(panel("table", "Veri akışının sürekliliği", (12, y, 12, 7), f"""
SELECT
  {kname('h.kavsak_id')} AS kavsak,
  h.mesaj,
  h.kayip_mesaj,
  m.pencere,
  greatest(toInt64(h.beklenen) - toInt64(m.pencere), 0) AS eksik_pencere
FROM
(
  SELECT kavsak_id,
    count() AS mesaj,
    greatest(toInt64(max(seq)) - toInt64(uniqExact(seq)), 0) AS kayip_mesaj,
    toUInt64(floor(max(sim_zamani) / {WINDOW_S})) AS beklenen
  FROM ham_olcumler
  WHERE {RUN}
  GROUP BY kavsak_id
) AS h
LEFT JOIN
(
  SELECT kavsak_id, count() AS pencere
  FROM metrikler FINAL
  WHERE {RUN}
  GROUP BY kavsak_id
) AS m USING (kavsak_id)
ORDER BY kavsak""", "Kayıp mesaj: seq sıra numarasındaki boşluklar. Eksik pencere: simülasyon süresine göre "
                    f"beklenen {WINDOW_S} sn'lik pencere sayısı ile Spark'ın ürettiği pencere sayısı farkı.",
    overrides=[
        col_override("kavsak", [display("Kavşak")]),
        col_override("mesaj", [display("Mesaj")]),
        col_override("kayip_mesaj", [display("Kayıp mesaj")]),
        col_override("pencere", [display("Pencere")]),
        col_override("eksik_pencere", [display("Eksik pencere")]),
    ], options={"showHeader": True, "cellHeight": "sm"}))
y += 7

dashboard = {
    "uid": UID,
    "title": "Adaptif Trafik Sinyal Kontrolü",
    "description": "SUMO -> Kafka -> Spark -> karar servisi -> SUMO kapalı çevrimi. Üretici: grafana/build_dashboard.py",
    "tags": ["trafik", "sumo", "kafka", "spark", "clickhouse"],
    "timezone": "browser",
    "editable": True,
    "graphTooltip": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m", "5m"]},
    "schemaVersion": 39,
    "version": 1,
    "annotations": {"list": []},
    "templating": {"list": [{
        "name": "run_id",
        "label": "Koşu",
        "type": "query",
        "datasource": DS,
        "query": "SELECT run_id FROM kosular ORDER BY baslangic DESC",
        "definition": "SELECT run_id FROM kosular ORDER BY baslangic DESC",
        "refresh": 2,
        "sort": 0,
        "multi": False,
        "includeAll": False,
        "current": {},
        "options": [],
        "hide": 0,
    }]},
    "panels": panels,
}

os.makedirs(os.path.dirname(OUT), exist_ok=True)
with open(OUT, "w", encoding="utf-8") as f:
    json.dump(dashboard, f, ensure_ascii=False, indent=2)
    f.write("\n")
print(f"[grafana] {OUT} yazildi: {len(panels)} panel, kavsaklar: {', '.join(NAMES)}")
