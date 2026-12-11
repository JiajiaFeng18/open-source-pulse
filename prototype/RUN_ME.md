# Check-in progress run (Mac Terminal)

```bash
cd ~/Downloads/gap            # wherever you unzipped it
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1) Quick test: one hour (~1 min)
python ingestion/download.py --date 2026-11-02 --hours 0
python pipeline/build.py

# 2) Real run: the full day (24 files)
python ingestion/download.py --date 2026-11-02
python pipeline/build.py
```

Send back: output/summary.json and the 3 PNG files in output/.
