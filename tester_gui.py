#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
پنجره‌ی گرافیکی برای تستر کانفیگ (نسخه‌ی ۵)
============================================
یک پنجره با دکمه‌ی Start که مرحله‌به‌مرحله گزارش زنده می‌دهد
(جمع‌آوری، حذف تکراری، زنده‌یابی، تست اصلی) همراه با زمان هر مرحله،
و در پایان پیغام «پایان» و ساخت فایل CONFING.txt.

نحوه‌ی استفاده:
  - این فایل باید کنار فایل xray_config_tester_v5.py باشد.
  - python tester_gui.py
  - (برای ساخت .exe پایین همین فایل توضیح داده شده است.)
"""

import sys
import time
import queue
import threading
import traceback
from datetime import datetime

import tkinter as tk
from tkinter import scrolledtext

# هسته‌ی تست (همان نسخه‌ی ۵)
try:
    import xray_config_tester_v5 as core
except Exception as e:
    raise SystemExit(
        "فایل xray_config_tester_v5.py پیدا نشد.\n"
        "این برنامه باید کنار آن فایل قرار بگیرد.\n"
        f"جزئیات: {e}"
    )

# ============================================================
# لیست لینک‌ها — همین‌جا ویرایش کن (باید همان لیست مدنظرت باشد)
# ============================================================
URLS = [
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/v2ray/all_sub.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/v2ray/super-sub.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/filtered/subs/hysteria2.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/filtered/subs/vmess.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/filtered/subs/vless.txt",
    "https://raw.githubusercontent.com/MatinGhanbari/v2ray-configs/main/subscriptions/filtered/subs/ss.txt",
    "https://raw.githubusercontent.com/rtwo2/FastNodes/main/sub/everything.txt",
    "https://raw.githubusercontent.com/rtwo2/FastNodes/main/sub/countries/IR.txt",
    "https://raw.githubusercontent.com/awesome-vpn/awesome-vpn/master/all",
    "https://ghp.ci/https://raw.githubusercontent.com/free18/v2ray/refs/heads/main/v.txt",
    "https://www.xrayvip.com/free.txt",
]


# ============================================================
# پل ارتباطی بین نخِ کار و پنجره (صف پیام، thread-safe)
# ============================================================
msg_queue: "queue.Queue[str]" = queue.Queue()


class QueueWriter:
    """خروجی print های هسته را به صف می‌فرستد تا در پنجره نمایش داده شود."""
    def write(self, text):
        if text:
            msg_queue.put(text)

    def flush(self):
        pass


def gui_log(text: str):
    msg_queue.put(text + "\n")


def _emit_progress(info: dict, phase: str = "تست"):
    """از داخل مرحله‌ها فراخوانی می‌شود؛ یک خط پیشرفت برای نوار بالای پنجره می‌فرستد."""
    done, total = info["done"], info["total"]
    pct = (done / total * 100) if total else 0
    eta = info["eta_sec"]
    if eta >= 60:
        eta_txt = f"~{eta/60:.0f} دقیقه باقی‌مانده"
    else:
        eta_txt = f"~{eta:.0f} ثانیه باقی‌مانده"
    msg_queue.put(f"__PROGRESS__[{phase}] {done:,} از {total:,}  ({pct:.0f}٪)  |  "
                  f"سالم/زنده: {info['good']}  |  {eta_txt}")


def _hms() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _fmt_dur(seconds: float) -> str:
    m, s = divmod(int(seconds), 60)
    if m:
        return f"{m} دقیقه و {s} ثانیه"
    return f"{s} ثانیه"


# ============================================================
# اجرای کامل پایپ‌لاین با گزارش زمانیِ هر مرحله
# (هم‌منطق با تابع run() در نسخه‌ی ۵)
# ============================================================
def run_pipeline():
    old_stdout = sys.stdout
    sys.stdout = QueueWriter()          # print های هسته → پنجره
    core.STOP_EVENT.clear()             # شروع تازه: پرچم توقف پاک شود
    t_start = time.time()
    try:
        gui_log("=" * 50)
        gui_log(f"🚀 شروع برنامه: {_hms()}")
        gui_log("=" * 50)

        core.check_xray_binary()
        cache = core.load_cache()

        if core._hours_since(cache.get("created", "")) >= core.RESET_EVERY_HOURS:
            gui_log(f"♻️ چرخه‌ی {core.RESET_EVERY_HOURS} ساعته رسید — لیست از صفر شروع می‌شود.")
            cache = core._fresh_cache()

        # --- مرحله ۱: جمع‌آوری ---
        t = time.time()
        gui_log(f"\n📥 [۱] جمع‌آوری کانفیگ‌ها — شروع {_hms()}")
        configs, link_report = core.fetch_with_report(URLS, cache)
        if not configs:
            gui_log("❌ هیچ کانفیگی دریافت نشد!")
            core.save_cache(cache)
            return
        gui_log(f"✔ جمع‌آوری تمام شد — {len(configs)} کانفیگ — {_fmt_dur(time.time()-t)}")

        # --- مرحله ۲: حذف تکراری ---
        t = time.time()
        configs = core.dedup_configs(configs)
        gui_log(f"🧹 [۲] بعد از حذف تکراری: {len(configs)} — {_fmt_dur(time.time()-t)}")

        # --- مرحله ۳: تصمیم cache ---
        to_test, skipped, sig_map = core.classify_by_cache(configs, cache)
        gui_log(f"🧠 [۳] برای تست: {len(to_test)}  |  رد از cache: {len(skipped)}")

        # --- مرحله ۴: زنده‌یابی (پیش‌فیلتر TCP) ---
        candidates = to_test
        if core.PREFILTER:
            t = time.time()
            gui_log(f"\n⚡ [۴] زنده‌یابی — شروع {_hms()}")
            candidates = core.prefilter(to_test, progress=lambda i: _emit_progress(i, "زنده‌یابی"))
            gui_log(f"✔ زنده‌یابی تمام شد — {len(candidates)} زنده — {_fmt_dur(time.time()-t)}")
        dead_by_prefilter = set(to_test) - set(candidates)

        # --- مرحله ۵: تست اصلی ---
        good, bad = ([], [])
        if candidates:
            t = time.time()
            gui_log(f"\n🔄 [۵] تست اصلی {len(candidates)} کانفیگ — شروع {_hms()}")
            good, bad = core.test_all(candidates, progress=lambda i: _emit_progress(i, "تست اصلی"))
            gui_log(f"✔ تست اصلی تمام شد — {len(good)} سالم — {_fmt_dur(time.time()-t)}")

        stopped = core.STOP_EVENT.is_set()

        # --- به‌روزرسانی cache: فقط بر اساس نتایج قطعی ---
        # (اگر کاربر وسط کار Stop زده، کانفیگ‌های تست‌نشده دست‌نخورده می‌مانند)
        now = core._now_iso()
        for (link, d, _) in good:
            sig = sig_map.get(link) or core.config_signature(link)
            cache["configs"][sig] = {"result": "good", "ping": round(d),
                                     "last_tested": now, "link": link}
        for (link, _, _) in bad:
            sig = sig_map.get(link) or core.config_signature(link)
            cache["configs"][sig] = {"result": "bad", "last_tested": now}
        # سرورهای مرده در پیش‌فیلتر فقط وقتی ثبت می‌شوند که زنده‌یابی کامل شده باشد
        if not stopped:
            for c in dead_by_prefilter:
                sig = sig_map.get(c) or core.config_signature(c)
                cache["configs"][sig] = {"result": "bad", "last_tested": now}
        core.save_cache(cache)

        # --- ساخت فایل تجمیعی CONFING ---
        core.write_confing_from_cache(cache, core.REMARK_TAG)
        total_good = sum(1 for r in cache["configs"].values() if r.get("result") == "good")

        gui_log("\n" + "=" * 50)
        if stopped:
            gui_log(f"⛔ متوقف شد توسط کاربر: {_hms()}")
        else:
            gui_log(f"🏁 پایان: {_hms()}")
        gui_log(f"⏱ کل زمان اجرا: {_fmt_dur(time.time()-t_start)}")
        gui_log(f"📄 فایل به‌روز شد: {core.CONFING_FILE}")
        gui_log(f"✅ مجموع کانفیگ سالم در فایل: {total_good}")
        gui_log("=" * 50)

    except Exception:
        gui_log("\n❌ خطا در اجرا:\n" + traceback.format_exc())
    finally:
        sys.stdout = old_stdout
        msg_queue.put("__DONE__")


# ============================================================
# پنجره‌ی گرافیکی
# ============================================================
class App:
    def __init__(self, root):
        self.root = root
        root.title("تستر کانفیگ — نسخه‌ی ۵")
        root.geometry("760x520")

        top = tk.Frame(root)
        top.pack(fill="x", padx=10, pady=8)

        self.start_btn = tk.Button(top, text="▶  شروع (Start)", font=("Tahoma", 12, "bold"),
                                   bg="#2e7d32", fg="white", height=2, command=self.on_start)
        self.start_btn.pack(side="left")

        self.stop_btn = tk.Button(top, text="■  توقف (Stop)", font=("Tahoma", 12, "bold"),
                                  bg="#b71c1c", fg="white", height=2, state="disabled",
                                  command=self.on_stop)
        self.stop_btn.pack(side="left", padx=8)

        self.status = tk.Label(top, text="آماده", font=("Tahoma", 11), fg="#555")
        self.status.pack(side="left", padx=14)

        # نوار پیشرفت دائمی (ETA و درصد) — همیشه جلوی چشم
        self.progress = tk.Label(root, text="", font=("Tahoma", 12, "bold"),
                                 fg="#0d47a1", anchor="w")
        self.progress.pack(fill="x", padx=12, pady=(0, 4))

        self.box = scrolledtext.ScrolledText(root, font=("Consolas", 10), wrap="word",
                                             bg="#1e1e1e", fg="#e0e0e0", insertbackground="white")
        self.box.pack(fill="both", expand=True, padx=10, pady=(0, 10))

        self.poll()

    def on_start(self):
        self.start_btn.config(state="disabled", text="در حال اجرا…")
        self.stop_btn.config(state="normal")
        self.status.config(text="در حال اجرا…", fg="#e65100")
        self.progress.config(text="")
        self.box.delete("1.0", "end")
        threading.Thread(target=run_pipeline, daemon=True).start()

    def on_stop(self):
        core.STOP_EVENT.set()
        self.stop_btn.config(state="disabled")
        self.status.config(text="در حال توقف… (صبر کن کارهای فعلی تمام شوند)", fg="#b71c1c")

    def poll(self):
        try:
            while True:
                item = msg_queue.get_nowait()
                if item == "__DONE__":
                    self.start_btn.config(state="normal", text="▶  شروع (Start)")
                    self.stop_btn.config(state="disabled")
                    if core.STOP_EVENT.is_set():
                        self.status.config(text="متوقف شد ⛔", fg="#b71c1c")
                    else:
                        self.status.config(text="پایان ✔", fg="#2e7d32")
                        self.progress.config(text="")
                elif item.startswith("__PROGRESS__"):
                    self.progress.config(text="⏳ " + item[len("__PROGRESS__"):])
                else:
                    self.box.insert("end", item)
                    self.box.see("end")
        except queue.Empty:
            pass
        self.root.after(120, self.poll)


def main():
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()


# ============================================================
# ساخت فایل اجرایی (.exe) روی ویندوز
# ============================================================
# 1) نصب ابزار:
#       pip install pyinstaller
# 2) در همان پوشه‌ای که این فایل و xray_config_tester_v5.py هستند:
#       pyinstaller --onefile --windowed --name ConfigTester tester_gui.py
# 3) فایل اجرایی در پوشه‌ی dist\ConfigTester.exe ساخته می‌شود.
#
# نکته‌ها:
#  - xray.exe داخل exe بسته نمی‌شود؛ همان مسیر XRAY_PATH در نسخه‌ی ۵
#    باید درست باشد (مثلاً C:\xray\xray.exe).
#  - فایل‌های CONFING.txt و tester_cache.json کنار محل اجرای exe
#    ساخته می‌شوند، پس exe را در یک پوشه‌ی ثابت نگه دار.
# ============================================================
