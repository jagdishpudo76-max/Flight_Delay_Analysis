# Flight Delay Analysis (PySpark)

**Rungta International Skills University – School of Information Technology – MCA**
**PS No.:** 6  |  **Language:** Python 3 (PySpark)

## 1. Problem Statement
Analyse a large airline flight dataset using PySpark to calculate the average departure
delay per origin airport, find the on-time percentage of each airline, and identify the
most punctual airline.

Input file `flights.csv` has columns: `FlightNo, Airline, Origin, Dest, DepDelay` (minutes).
**Rule:** a flight is *delayed* only if `DepDelay > 15`; otherwise it is *on time*
(so exactly 15 minutes is on time).

## 2. Concepts Used
DataFrames, explicit schema, null handling, `when()/otherwise()`, `groupBy()` + aggregations,
Parquet partitioning (`partitionBy`).

## 3. Approach
1. Create a SparkSession and define a schema (`DepDelay` as `IntegerType`).
2. Read the CSV in PERMISSIVE mode. Invalid values such as `NA` become `null`.
3. Print `Flight <No> skipped: missing DepDelay.` for null rows and filter them out.
4. `groupBy("Origin")` + `avg("DepDelay")` gives the average delay per airport.
5. `when(DepDelay <= 15, 1).otherwise(0)` summed and divided by flight count x 100
   gives the on-time % per airline.
6. The airline with the highest on-time % is the most punctual (ties: more flights wins).
7. Save valid data as Parquet, partitioned by `Airline`.

## 4. How to Run
```
pip install pyspark pandas pyarrow
python flights.py                # uses flights.csv
python flights.py test1.csv      # run a specific test case
# or
spark-submit flights.py test1.csv
```
Requires Java 17.

## 5. Test Cases
| # | File | Scenario | Expected Output |
|---|------|----------|-----------------|
| 1 | test1.csv | Normal input | DEL avg 40.00, BOM avg 0.00 |
| 2 | test2.csv | Boundary (delay = 15) | UK505 is On time (100%) |
| 3 | test3.csv | Invalid input (NA) | Flight SG404 skipped: missing DepDelay. Valid flights processed: 2 |
| 4 | test4.csv | Different valid scenario | AI 50.00%, 6E 100.00%, most punctual: 6E |

## 6. Sample Output (flights.csv)
```
Flight SG404 skipped: missing DepDelay.
Valid flights processed: 9
Origin avg delay: BLR 5.0 | BOM 20.0 | DEL 25.4 | HYD 10.0
On-time %: AI 33.33 | UK 100.0 | 6E 100.0
Most punctual airline: 6E
```
Parquet output: `output/flights_parquet/Airline=AI`, `Airline=6E`, `Airline=UK`.

## 7. Note (Windows)
Spark's Parquet write on Windows needs `winutils.exe`. On this machine it failed to start
(exit code -1073741515), so the script falls back to pandas/pyarrow for the partitioned
Parquet write. All processing is still done in PySpark.

## 8. Conclusion
The project reads and validates flight data, handles invalid delays, computes airport-wise
average delay and airline-wise on-time percentage, finds the most punctual airline, and stores
the results as Airline-partitioned Parquet. All four test cases give the expected output.
