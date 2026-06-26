# V2Ray / Xray Config Tester

A desktop tool that collects free V2Ray/Xray subscription links, removes duplicates,
filters out dead servers, and runs a **real connectivity + latency test** using the
actual `xray-core` engine — then saves the working, low-ping configs to a single file.

It behaves like a real client (not a fake TCP-only check), so its results match what
you actually get when you import the configs into a real app.

---

## Features

- Collects configs from multiple subscription links (plain or Base64).
- Supports **VMess, VLESS (incl. Reality + XHTTP), Trojan, Shadowsocks, Hysteria2**.
- Removes duplicates by real connection identity (ignores the display name).
- **Two-stage testing** for speed:
  - Stage A: fast TCP pre-filter to drop dead servers.
  - Stage B: real tunnel test through `xray-core` with a strict latency threshold.
- Strict quality check: warm-up request + multiple measured pings, median ≤ threshold,
  plus a jitter guard, so only **stable, fast** configs pass.
- A persistent cache between runs:
  - New configs are tested.
  - Previously-good configs are re-verified every run.
  - Recently-dead configs are skipped for a while, then retried later.
  - The full list resets every few days.
- A single aggregated output file (`CONFING.txt`) that always contains only the
  **currently working** configs, sorted by ping, each tagged with a fixed remark.
- A simple GUI with **Start / Stop** and a live **progress bar + ETA**.

---

## Requirements

- **Python 3.9+** (Windows, Linux, or macOS)
- Python packages:
  ```
  pip install requests pysocks
  ```
- **xray-core** binary (the engine that actually runs the tunnels):
  - Download from: https://github.com/XTLS/Xray-core/releases
  - Pick the archive for your OS (e.g. `Xray-windows-64.zip`), extract it,
    and note the path to `xray` (or `xray.exe`).

---

## Setup

1. Put these files in one folder:
   - `xray_config_tester_v5.py`  (the engine + all logic)
   - `tester_gui.py`             (the window with Start/Stop)
   - the `xray` / `xray.exe` binary

2. Open `xray_config_tester_v5.py` and edit the settings near the top:

   | Setting | What it does |
   |---|---|
   | `XRAY_PATH` | Full path to your xray binary, e.g. `r"C:\xray\xray.exe"` or `"./xray"` |
   | `MAX_DELAY_MS` | Max acceptable ping in ms (default `300`) |
   | `MAX_WORKERS` | Concurrent tunnel tests (lower it on low-RAM machines) |
   | `PREFILTER_WORKERS` | Concurrency of the fast TCP pre-filter |
   | `REMARK_TAG` | The fixed name written on every config (change this to your own) |
   | `RESET_EVERY_HOURS` | How often the aggregated list resets (default `120` = 5 days) |

3. (Optional) Edit the subscription links list (`URLS`) at the top of `tester_gui.py`.

---

## Usage

### GUI (recommended)
```
python tester_gui.py
```
Click **Start**. Watch the live progress bar and ETA. When it finishes, the working
configs are written to **`CONFING.txt`** in the same folder.

### Command line (no window)
```
python xray_config_tester_v5.py
```

---

## Output files

| File | Description |
|---|---|
| `CONFING.txt` | The main result: currently-working configs, sorted by ping, with your remark. Lines starting with `#` are ping comments. |
| `tester_cache.json` | Internal memory between runs. Do not edit. |
| `update_report_*.txt` | Per-link update report (new / changed / unchanged). |

---

## Build a Windows .exe (optional)

```
pip install pyinstaller
python -m PyInstaller --onefile --windowed --name ConfigTester tester_gui.py
```
The executable appears in `dist\ConfigTester.exe`. Keep `xray.exe` and
`xray_config_tester_v5.py` next to it in a fixed folder.

---

## Notes & limitations

- **Test where you use it.** Results reflect the network of the machine running the
  test. If you need configs that work from a specific country, run the tester from
  there — testing from a different location can produce false positives.
- Hysteria2 configs that use `obfs=salamander` or port-hopping may not pass with the
  current simple parser.
- This tool only **tests** configs from public sources; it does not create or host any
  servers.

---

## License

For personal use. The bundled `xray-core` binary is a separate project with its own
license (see https://github.com/XTLS/Xray-core).
