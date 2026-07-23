import sys
import pandas as pd

frame = pd.read_parquet(sys.argv[1])
print(frame.info())
print(frame.head(20).to_string(index=False))

