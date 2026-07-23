from pathlib import Path
import pandas as pd

required = ["reviews", "review_topics", "businesses", "business_metrics",
            "business_topic_metrics", "category_topic_metrics",
            "business_benchmarks", "market_insights"]
for name in required:
    path = Path("data/curated") / f"{name}.parquet"
    frame = pd.read_parquet(path)
    print(f"OK {path}: {len(frame)} rows")
