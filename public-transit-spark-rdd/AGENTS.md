# Project Rules for Antigravity

## Core Rule: Strictly Spark RDDs Only
All Spark data processing, cleaning, transformation, and aggregation logic in `src/` **must** use **Spark RDD APIs** (`SparkContext`, `map`, `filter`, `flatMap`, `reduceByKey`, `groupByKey`, `join`, `distinct`, `aggregateByKey`, `Accumulator`, etc.).

- **Do NOT** use Spark DataFrames (`DataFrame`), Datasets, or Spark SQL (`SparkSession.sql`, `pyspark.sql.functions`, `pyspark.sql.types`, etc.) anywhere in the pipeline.
