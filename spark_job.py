from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("MySparkApp") \
    .getOrCreate()

products_data = [
    (1, "iPhone 15", "Smartphones", 89990, 50),
    (2, "Samsung Galaxy", "Smartphones", 65990, 35),
    (3, "MacBook Pro", "Laptops", 149990, 20),
    (4, "iPad Air", "Tablets", 49990, 40),
    (5, "Sony Headphones", "Accessories", 19990, 100),
    (6, "Gaming Mouse", "Peripherals", 4990, 150)
]

sales_data = [
    (1, 1, 2, 179980),
    (2, 2, 3, 197970),
    (3, 3, 1, 149990),
    (4, 4, 2, 99980),
    (5, 5, 5, 99950),
    (6, 6, 10, 49900)
]

df_products = spark.createDataFrame(
    products_data,
    ["product_id", "product_name", "category", "price", "stock_quantity"]
)

df_sales = spark.createDataFrame(
    sales_data,
    ["sale_id", "product_id", "quantity", "total_amount"]
)

print("Products table")
df_products.show()

print("Sales table")
df_sales.show()

result = df_products.join(df_sales, "product_id", "inner") \
    .groupBy("category") \
    .agg(
        F.sum("quantity").alias("total_quantity"),
        F.sum("total_amount").alias("total_revenue"),
        F.max("quantity").alias("max_quantity")
    )

print("Aggregation result")
result.show()

spark.stop()