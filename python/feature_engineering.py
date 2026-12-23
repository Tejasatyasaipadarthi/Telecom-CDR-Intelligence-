from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "data/processed/telecom_cdr_clean.csv"
OUT = ROOT / "outputs"


def main():
    spark = (SparkSession.builder
             .appName("Project41-CDR-FeatureEngineering")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(str(SRC))
        completed = df.filter(F.col("status") == "completed")

        outgoing = completed.groupBy("caller_id").agg(
            F.count("call_id").alias("outgoing_calls"),
            F.sum("duration_seconds").alias("outgoing_seconds"))
        incoming = completed.groupBy("receiver_id").agg(
            F.count("call_id").alias("incoming_calls"),
            F.sum("duration_seconds").alias("incoming_seconds"))

        outgoing = outgoing.withColumnRenamed("caller_id", "subscriber_id")
        incoming = incoming.withColumnRenamed("receiver_id", "subscriber_id")
        features = outgoing.join(incoming, "subscriber_id", "full")
        for c in ["outgoing_calls", "outgoing_seconds", "incoming_calls", "incoming_seconds"]:
            features = features.fillna({c: 0})
        features = (features
            .withColumn("total_calls", F.col("outgoing_calls") + F.col("incoming_calls"))
            .withColumn("total_seconds", F.col("outgoing_seconds") + F.col("incoming_seconds")))

        contacts_out = completed.select(F.col("caller_id").alias("subscriber_id"), F.col("receiver_id").alias("contact_id"))
        contacts_in = completed.select(F.col("receiver_id").alias("subscriber_id"), F.col("caller_id").alias("contact_id"))
        contacts = contacts_out.union(contacts_in).distinct().groupBy("subscriber_id").agg(F.count("contact_id").alias("unique_contacts"))
        features = features.join(contacts, "subscriber_id", "left").fillna({"unique_contacts": 0})

        edges = completed.groupBy("caller_id", "receiver_id").agg(
            F.count("call_id").alias("call_count"),
            F.sum("duration_seconds").alias("total_seconds"))
        OUT.mkdir(exist_ok=True)
        features.toPandas().to_csv(OUT / "vertex_features.csv", index=False)
        edges.toPandas().to_csv(OUT / "edges.csv", index=False)
        print(f"Created {features.count()} subscriber feature rows and {edges.count()} directed edges in outputs/")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
