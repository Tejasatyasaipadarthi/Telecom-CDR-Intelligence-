from pathlib import Path
import pandas as pd
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "data/raw/telecom_cdr.csv"
OUT = ROOT / "data/processed/telecom_cdr_clean.csv"

def main():
    df = pd.read_csv(SRC)
    df["call_timestamp"] = pd.to_datetime(df["call_timestamp"], errors="coerce")
    df["duration_seconds"] = pd.to_numeric(df["duration_seconds"], errors="coerce").fillna(0).clip(lower=0)
    df = df.dropna(subset=["caller_id", "receiver_id", "call_timestamp"])
    df = df[df["caller_id"] != df["receiver_id"]].drop_duplicates("call_id")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUT, index=False)
    print(f"Saved {len(df):,} cleaned records to {OUT}")
if __name__ == "__main__": main()
