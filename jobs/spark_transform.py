"""
spark_transform.py
------------------
Spark Job — تنظيف ومعالجة بيانات المبيعات
Input:   HDFS /pipeline/raw/{date}/
Output:  HDFS /pipeline/processed/ (Parquet)
         PostgreSQL pipeline_db tables
"""

import sys
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType, DateType
)

# ─── Spark Session ──────────────────────────────
def create_spark_session():
    return (
        SparkSession.builder
        .appName("EcommerceSalesPipeline")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", f"hdfs://{os.getenv('HDFS_NAMENODE', 'namenode:9000')}")
        .getOrCreate()
    )

# ─── Read Data ──────────────────────────────────
def read_sales(spark, hdfs_path: str):
    print(f"📂 Reading sales from: {hdfs_path}")
    return spark.read.csv(hdfs_path, header=True, inferSchema=True)

def read_weather(spark, hdfs_path: str):
    print(f"🌤️  Reading weather from: {hdfs_path}")
    return spark.read.csv(hdfs_path, header=True, inferSchema=True)

# ─── Clean Sales Data ───────────────────────────
def clean_sales(df):
    print("🧹 Cleaning sales data...")

    original_count = df.count()

    df_clean = (
        df
        # إزالة الصفوف اللي فيها null في الأعمدة المهمة
        .dropna(subset=["order_id", "sale_date", "total_amount", "category"])

        # إزالة الطلبات بقيم سالبة (خطأ في البيانات)
        .filter(F.col("total_amount") > 0)

        # إزالة الكمية صفر
        .filter(F.col("quantity") > 0)

        # ملء المدن الفاضية بـ "Unknown"
        .withColumn("city", F.coalesce(F.col("city"), F.lit("Unknown")))

        # تحويل sale_date لـ DateType
        .withColumn("sale_date", F.to_date(F.col("sale_date"), "yyyy-MM-dd"))

        # فلترة الطلبات المكتملة فقط
        .filter(F.col("status").isin(["Completed", "Pending"]))

        # تنظيف نص category
        .withColumn("category", F.trim(F.upper(F.col("category"))))
    )

    cleaned_count = df_clean.count()
    removed = original_count - cleaned_count
    print(f"  ✅ Original: {original_count:,} | After cleaning: {cleaned_count:,} | Removed: {removed:,}")

    return df_clean

# ─── Transformations ────────────────────────────
def daily_summary_by_category(sales_df):
    """إجمالي المبيعات اليومي حسب الكاتيجوري والمدينة"""
    return (
        sales_df
        .groupBy("sale_date", "category", "city")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.sum("quantity").alias("total_units_sold"),
        )
        .withColumn("total_revenue",   F.round(F.col("total_revenue"), 2))
        .withColumn("avg_order_value", F.round(F.col("avg_order_value"), 2))
        .orderBy("sale_date", "category")
    )

def top_products(sales_df):
    """أكتر المنتجات مبيعاً"""
    today = datetime.now().strftime("%Y-%m-%d")
    return (
        sales_df
        .groupBy("product_name", "category")
        .agg(
            F.sum("quantity").alias("total_sold"),
            F.sum("total_amount").alias("total_revenue"),
        )
        .withColumn("total_revenue", F.round(F.col("total_revenue"), 2))
        .withColumn("report_date", F.lit(today).cast(DateType()))
        .orderBy(F.col("total_revenue").desc())
        .limit(50)
    )

def weather_sales_join(sales_df, weather_df):
    """ربط بيانات المبيعات بالطقس"""
    daily_sales = (
        sales_df
        .groupBy("sale_date")
        .agg(
            F.sum("total_amount").alias("total_revenue"),
            F.count("order_id").alias("total_orders"),
        )
    )

    weather_clean = (
        weather_df
        .withColumn("sale_date", F.to_date(F.col("sale_date"), "yyyy-MM-dd"))
        .select("sale_date", "temp_avg", "precipitation")
    )

    return (
        daily_sales
        .join(weather_clean, on="sale_date", how="left")
        .withColumn("total_revenue", F.round(F.col("total_revenue"), 2))
        .orderBy("sale_date")
    )

# ─── Save to PostgreSQL ─────────────────────────
def save_to_postgres(df, table_name: str):
    """يحفظ DataFrame في PostgreSQL"""
    jdbc_url = "jdbc:postgresql://postgres:5432/pipeline_db"
    props = {
        "user":     "pipeline",
        "password": "pipeline",
        "driver":   "org.postgresql.Driver"
    }

    print(f"💾 Saving {df.count():,} rows → PostgreSQL.{table_name}")
    (
        df.write
        .mode("append")
        .jdbc(jdbc_url, table_name, properties=props)
    )
    print(f"  ✅ Saved to {table_name}")

# ─── Save to HDFS ───────────────────────────────
def save_to_hdfs(df, hdfs_path: str):
    """يحفظ DataFrame كـ Parquet في HDFS"""
    print(f"📦 Saving to HDFS: {hdfs_path}")
    df.write.mode("overwrite").parquet(hdfs_path)
    print(f"  ✅ Saved as Parquet")

# ─── Main ───────────────────────────────────────
def main():
    today = datetime.now().strftime("%Y/%m/%d")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("\n" + "═"*50)
    print("  🚀 Sales Pipeline Spark Job")
    print("═"*50 + "\n")

    # 1. قرا البيانات من HDFS
    sales_raw   = read_sales(spark,   f"hdfs://namenode:9000/pipeline/raw/{today}/sales_data.csv")
    weather_raw = read_weather(spark, f"hdfs://namenode:9000/pipeline/raw/{today}/weather.csv")

    # 2. نضف البيانات
    sales_clean = clean_sales(sales_raw)

    # 3. احفظ الداتا النظيفة في HDFS كـ Parquet
    save_to_hdfs(sales_clean, f"hdfs://namenode:9000/pipeline/processed/sales/{today}")

    # 4. Transformations
    summary_df = daily_summary_by_category(sales_clean)
    products_df = top_products(sales_clean)
    weather_sales_df = weather_sales_join(sales_clean, weather_raw)

    # 5. احفظ في PostgreSQL
    save_to_postgres(summary_df,     "daily_sales_summary")
    save_to_postgres(products_df,    "top_products")
    save_to_postgres(weather_sales_df, "weather_sales_correlation")

    print("\n✅ Pipeline completed successfully!")
    print(f"  Records processed: {sales_clean.count():,}")

    spark.stop()

if __name__ == "__main__":
    main()
