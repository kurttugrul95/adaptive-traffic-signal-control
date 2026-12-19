"""Esik tabanli karar mantigi. SUMO'dan habersizdir; yalnizca gosterge mesajlarini (Mesaj 2) gorur.

Kurallar:
- avg_queue_length >= high_on olan ardisik N pencere -> yuksek yogunluk planina gec.
- Yuksek plandayken avg_queue_length < high_off olan ardisik N pencere -> varsayilan plana don.
  (high_off < high_on: histerezis; aradaki degerlerde plan degismez.)
- Iki plan degisikligi arasinda en az min_interval_s simulasyon saniyesi gecer.
"""


class JunctionController:
    def __init__(self, thresholds, consecutive_windows, min_interval_s,
                 default_plan="plan_default", high_plan="plan_high"):
        if not thresholds["high_off"] < thresholds["high_on"]:
            raise ValueError("histerezis icin high_off < high_on olmali")
        self.high_on = thresholds["high_on"]
        self.high_off = thresholds["high_off"]
        self.low_below = thresholds["low_below"]
        self.needed = consecutive_windows
        self.min_interval_s = min_interval_s
        self.default_plan = default_plan
        self.high_plan = high_plan
        self.plan = default_plan
        self.streak = 0
        self.last_switch_s = None

    def density(self, queue):
        if queue >= self.high_on:
            return "high"
        return "low" if queue < self.low_below else "medium"

    def decide(self, indicator):
        """Gosterge mesajindan karar uretir: decision, from_plan_id, to_plan_id, density_level, reason."""
        queue = indicator["avg_queue_length"]
        now = indicator["window_end_sim_s"]
        in_high = self.plan == self.high_plan
        signal = queue < self.high_off if in_high else queue >= self.high_on
        self.streak = self.streak + 1 if signal else 0

        previous = self.plan
        state = "sakin" if in_high else "yuksek yogunluk"
        if self.streak < self.needed:
            reason = f"{self.streak}/{self.needed} ardisik pencerede {state}"
        elif self.last_switch_s is not None and now - self.last_switch_s < self.min_interval_s:
            reason = f"minimum kontrol araligi ({self.min_interval_s} sn) dolmadi"
        else:
            self.plan = self.default_plan if in_high else self.high_plan
            self.last_switch_s = now
            reason = f"{self.streak} ardisik pencerede {state}"
            self.streak = 0

        return {
            "decision": "keep" if previous == self.plan else "switch",
            "from_plan_id": previous,
            "to_plan_id": self.plan,
            "density_level": self.density(queue),
            "reason": reason,
        }
