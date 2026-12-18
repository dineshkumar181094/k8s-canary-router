"""Keep the driver alive across a controller handoff, then run a second action."""
from pathlib import Path
from time import monotonic, sleep

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
try:
    count = spark.range(1000, numPartitions=2).count()
    if count != 1000:
        raise RuntimeError("First action returned an unexpected result")
    print("First action complete, waiting for release", flush=True)
    deadline = monotonic() + 300
    while not Path("/tmp/finish-demo").exists():
        if monotonic() >= deadline:
            raise TimeoutError("Demo did not release the driver within five minutes")
        sleep(1)
    result = spark.range(1000, numPartitions=2).groupBy().sum("id").first()[0]
    if result != 499500:
        raise RuntimeError("Second action returned an unexpected result")
    print(f"Second action complete, sum={result}", flush=True)
finally:
    spark.stop()
