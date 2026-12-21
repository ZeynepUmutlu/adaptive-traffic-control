import unittest

from decision import IntersectionController

CFG = {
    "consecutive_high_windows": 3,
    "exit": {"doluluk": 0.45, "consecutive_windows": 3},
    "min_control_interval_s": 90,
}


def metric(t, level, yon="ana", occ=0.7):
    return {"pencere_bitis": t, "yogunluk_duzeyi": level, "en_yogun_yon": yon, "doluluk": occ}


class DecisionTests(unittest.TestCase):
    def test_no_switch_before_n_windows(self):
        c = IntersectionController(CFG)
        self.assertIsNone(c.update(metric(15, "yuksek")))
        self.assertIsNone(c.update(metric(30, "yuksek")))

    def test_switch_after_n_windows(self):
        c = IntersectionController(CFG)
        c.update(metric(15, "yuksek"))
        c.update(metric(30, "yuksek"))
        r = c.update(metric(45, "yuksek"))
        self.assertEqual(r["yeni_plan"], "ana_oncelikli")
        self.assertEqual(r["eski_plan"], "normal")

    def test_direction_yan(self):
        c = IntersectionController(CFG)
        for t in (15, 30):
            c.update(metric(t, "yuksek", yon="yan"))
        self.assertEqual(c.update(metric(45, "yuksek", yon="yan"))["yeni_plan"], "yan_oncelikli")

    def test_flapping_does_not_switch(self):
        c = IntersectionController(CFG)
        for i, level in enumerate(["yuksek", "orta"] * 6):
            self.assertIsNone(c.update(metric(15 * (i + 1), level)))

    def test_hysteresis_keeps_plan(self):
        c = IntersectionController(CFG)
        for t in (15, 30, 45):
            c.update(metric(t, "yuksek"))
        for t in range(60, 300, 15):  # doluluk 0.5: yuksek degil ama cikis esiginin (0.45) ustunde
            self.assertIsNone(c.update(metric(t, "orta", occ=0.5)))
        self.assertEqual(c.plan, "ana_oncelikli")

    def test_return_to_normal_after_low(self):
        c = IntersectionController(CFG)
        for t in (15, 30, 45):
            c.update(metric(t, "yuksek"))
        res = [c.update(metric(t, "dusuk", occ=0.2)) for t in range(60, 300, 15)]
        changes = [r for r in res if r]
        self.assertEqual(len(changes), 1)
        self.assertEqual(changes[0]["yeni_plan"], "normal")

    def test_min_interval_blocks_early_return(self):
        c = IntersectionController(CFG)
        for t in (15, 30, 45):  # degisim t=45
            c.update(metric(t, "yuksek"))
        for t in (60, 75, 90, 105, 120):  # 90 sn dolmadi
            self.assertIsNone(c.update(metric(t, "dusuk", occ=0.2)))
        r = c.update(metric(135, "dusuk", occ=0.2))  # 135-45 = 90
        self.assertEqual(r["yeni_plan"], "normal")


class ExitQueueTests(unittest.TestCase):
    def test_stays_while_queue_high_then_returns(self):
        cfg = dict(CFG, exit={"doluluk": 0.45, "kuyruk_arac": 3, "consecutive_windows": 3})
        c = IntersectionController(cfg)
        for t in (15, 30, 45):
            c.update(metric(t, "yuksek"))
        for t in range(60, 300, 15):  # doluluk dusuk ama kuyruk hala yuksek
            m = metric(t, "dusuk", occ=0.05)
            m["kuyruk_arac"] = 5
            self.assertIsNone(c.update(m))
        self.assertEqual(c.plan, "ana_oncelikli")
        change = None
        for t in range(300, 400, 15):  # kuyruk de dusunce normale doner
            m = metric(t, "dusuk", occ=0.05)
            m["kuyruk_arac"] = 1
            change = change or c.update(m)
        self.assertEqual(change["yeni_plan"], "normal")

    def test_single_window_direction_flip_keeps_plan(self):
        c = IntersectionController(dict(CFG, direction_consecutive_windows=4, min_control_interval_s=0))
        for t in (15, 30):
            c.update(metric(t, "yuksek", yon="yan"))
        self.assertEqual(c.update(metric(45, "yuksek", yon="yan"))["yeni_plan"], "yan_oncelikli")
        # tek pencerelik ana cikisi plani degistirmez
        self.assertIsNone(c.update(metric(60, "yuksek", yon="ana")))
        self.assertIsNone(c.update(metric(75, "yuksek", yon="yan")))
        self.assertEqual(c.plan, "yan_oncelikli")

    def test_sustained_direction_change_switches_plan(self):
        c = IntersectionController(dict(CFG, direction_consecutive_windows=4, min_control_interval_s=0))
        for t in (15, 30, 45):
            c.update(metric(t, "yuksek", yon="yan"))
        self.assertEqual(c.plan, "yan_oncelikli")
        for t in (60, 75, 90):
            self.assertIsNone(c.update(metric(t, "yuksek", yon="ana")))
        r = c.update(metric(105, "yuksek", yon="ana"))
        self.assertEqual((r["eski_plan"], r["yeni_plan"]), ("yan_oncelikli", "ana_oncelikli"))


if __name__ == "__main__":
    unittest.main()
