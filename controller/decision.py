"""Kavsak basina esik tabanli karar mantigi (Kafka'dan bagimsiz, test edilebilir)."""


class IntersectionController:
    def __init__(self, cfg, plans=None):
        self.n = cfg["consecutive_high_windows"]
        self.exit_occ = cfg["exit"]["doluluk"]
        self.exit_n = cfg["exit"]["consecutive_windows"]
        self.exit_q = cfg["exit"].get("kuyruk_arac")
        self.min_interval = cfg["min_control_interval_s"]
        self.plans = plans or {"normal": "normal", "ana": "ana_oncelikli", "yan": "yan_oncelikli"}
        self.plan = self.plans["normal"]
        self.high = 0
        self.low = 0
        self.last_change = None

    def _interval_ok(self, t):
        return self.last_change is None or t - self.last_change >= self.min_interval

    def update(self, m):
        """m: pencere metrigi. Plan degisirse sozluk, degismezse None dondurur."""
        t = m["pencere_bitis"]
        self.high = self.high + 1 if m["yogunluk_duzeyi"] == "yuksek" else 0
        q_ok = self.exit_q is None or m.get("kuyruk_arac", 0) < self.exit_q
        self.low = self.low + 1 if (m["doluluk"] < self.exit_occ and q_ok) else 0

        target = None
        if self.high >= self.n:
            target = self.plans["yan"] if m.get("en_yogun_yon") == "yan" else self.plans["ana"]
        elif self.plan != self.plans["normal"] and self.low >= self.exit_n:
            target = self.plans["normal"]

        if target is None or target == self.plan or not self._interval_ok(t):
            return None
        old, self.plan, self.last_change = self.plan, target, t
        return {
            "eski_plan": old,
            "yeni_plan": target,
            "gerekce": {
                "yogunluk_duzeyi": m["yogunluk_duzeyi"],
                "en_yogun_yon": m.get("en_yogun_yon"),
                "doluluk": m["doluluk"],
                "ardisik_yuksek": self.high,
                "ardisik_dusuk": self.low,
            },
        }
