from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()

df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "val"])
df.show()

print("Spark works")
spark.stop()