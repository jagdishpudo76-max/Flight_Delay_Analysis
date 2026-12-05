import os
os.environ["HADOOP_HOME"] = r"C:\Users\JAGDEESH PUDO\Documents\Setup Files\hadoop"
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

import sys
from pyspark.sql import SparkSession

from pyspark.sql.functions import col, avg, when, count, sum as _sum, round as _round
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# CSV ka path: command me diya ho to wo, warna flights.csv
path = sys.argv[1] if len(sys.argv) > 1 else "flights.csv"

spark = SparkSession.builder.appName("FlightDelayAnalysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Schema
schema = StructType([
    StructField("FlightNo", StringType(), True),
    StructField("Airline",  StringType(), True),
    StructField("Origin",   StringType(), True),
    StructField("Dest",     StringType(), True),
    StructField("DepDelay", IntegerType(), True),
])

# CSV read (NA jaisi value null ban jaayegi)
df = spark.read.csv(path, header=True, schema=schema, mode="PERMISSIVE")

# Invalid rows skip karo
for r in df.filter(col("DepDelay").isNull()).collect():
    print(f"Flight {r['FlightNo']} skipped: missing DepDelay.")

valid = df.filter(col("DepDelay").isNotNull())
print("Valid flights processed:", valid.count())

# Origin airport ka average delay
print("\nAverage delay per origin airport:")
valid.groupBy("Origin") \
     .agg(_round(avg("DepDelay"), 2).alias("AvgDelay")) \
     .orderBy("Origin").show()

# Airline ka on-time percentage
ontime = valid.groupBy("Airline").agg(
    count("*").alias("TotalFlights"),
    _round(_sum(when(col("DepDelay") <= 15, 1).otherwise(0)) / count("*") * 100, 2)
        .alias("OnTimePct")
)
print("On-time percentage per airline:")
ontime.show()

# Sabse punctual airline (tie ho to jiske zyada flights hon)
best = ontime.orderBy(col("OnTimePct").desc(), col("TotalFlights").desc()).first()
print("Most punctual airline:", best["Airline"])

# Parquet save, Airline se partitioned
valid.toPandas().to_parquet("output/flights_parquet", partition_cols=["Airline"], index=False)
print("Parquet saved in output/flights_parquet")

spark.stop()