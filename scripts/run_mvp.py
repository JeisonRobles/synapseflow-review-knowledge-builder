from pathlib import Path
from review_knowledge_builder.config import load_config
from review_knowledge_builder.pipeline import PipelineRunner

if __name__ == "__main__":
    print(PipelineRunner(load_config()).build(Path("data/input/businesses.csv"), "mock"))

