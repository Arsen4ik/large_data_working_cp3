#!/usr/bin/env python3
"""Пакетная витрина магазина: загрузка, очистка, четыре вопроса, CSV.

Запуск из корня репозитория, после генерации data/events_full.csv.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


SRC_PATH = "data/events_full.csv"
OUT_PATH = "out/revenue_by_category"

SCHEMA = T.StructType(
    [
        T.StructField("event_time", T.TimestampType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("product_id", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("price", T.IntegerType()),
    ]
)

KNOWN_TYPES = ["view", "cart", "purchase"]


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("kt3-shop-batch")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_events(spark: SparkSession):
    if not os.path.exists(SRC_PATH):
        raise SystemExit(
            f"нет файла {SRC_PATH}. Сначала из корня репозитория:\n"
            "  python tools/generate_events.py tools/events_config.yaml"
        )
    # Явная схема: мусор в price становится null, а не превращает всю колонку в строку.
    # Время в CSV записано через пробел, не через 'T'.
    return (
        spark.read.option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(SRC_PATH, header=True, schema=SCHEMA)
    )


def clean(df):
    """Состав фильтров важен, порядок — нет: Spark склеит их в один проход.

    Считаем после каждого шага, чтобы сверить вклад фильтра с отчётом генератора.
    Пустой product_id не выкидываем: категория и цена у такой строки ещё
    отвечают на вопросы про выручку и воронку.
    """
    before = df.count()
    print(f"до очистки: {before}")

    df = df.dropDuplicates()
    after_dup = df.count()
    print(f"  dropDuplicates: удалено {before - after_dup}, осталось {after_dup}")

    df = df.dropna(subset=["user_id", "event_type", "price"])
    after_na = df.count()
    print(f"  dropna(user_id, event_type, price): удалено {after_dup - after_na}, осталось {after_na}")

    df = df.filter(F.col("price") > 0)
    after_price = df.count()
    print(f"  price > 0: удалено {after_na - after_price}, осталось {after_price}")

    df = df.filter(F.col("event_type").isin(KNOWN_TYPES))
    after = df.count()
    print(f"  известный event_type: удалено {after_price - after}, осталось {after}")

    # Четыре отчёта ниже читают один и тот же набор — материализуем его один раз.
    df = df.cache()
    after = df.count()
    print(f"очистка: было {before}, стало {after}, удалено {before - after}")
    return df


def question_counts(df):
    print("\nвопрос 1. события по типам")
    counts = df.groupBy("event_type").count().orderBy(F.col("count").desc())
    counts.show(truncate=False)
    return counts


def question_revenue(df):
    print("вопрос 2. выручка по категориям")
    revenue = (
        df.filter(F.col("event_type") == "purchase")
        .groupBy("category")
        .agg(F.sum("price").alias("revenue"), F.count("*").alias("orders"))
        .orderBy(F.col("revenue").desc())
    )
    revenue.show(truncate=False)
    total = revenue.agg(F.sum("revenue").alias("total")).collect()[0]["total"]
    print(f"выручка всего: {total}")
    for row in revenue.collect():
        share = 100.0 * row["revenue"] / total
        print(f"  {row['category']}: {row['revenue']} ({share:.1f}%), заказов {row['orders']}")
    return revenue


def question_top_viewed(df):
    print("\nвопрос 3. топ-3 товара по просмотрам")
    top_viewed = (
        df.filter(F.col("event_type") == "view")
        .groupBy("product_id")
        .count()
        .orderBy(F.col("count").desc(), F.col("product_id"))
        .limit(3)
    )
    top_viewed.show(truncate=False)
    return top_viewed


def question_funnel(df):
    print("вопрос 4. конверсия view → purchase по категориям")
    funnel = (
        df.groupBy("category")
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        )
        .withColumn(
            "conversion",
            F.when(
                F.col("views") > 0,
                F.round(F.col("purchases") / F.col("views"), 3),
            ).otherwise(F.lit(None)),
        )
        .orderBy(F.col("conversion").desc())
    )
    funnel.show(truncate=False)
    return funnel


def question_revenue_sql(spark):
    return spark.sql(
        """
        SELECT category,
               SUM(price) AS revenue,
               COUNT(*) AS orders
        FROM events
        WHERE event_type = 'purchase'
        GROUP BY category
        ORDER BY revenue DESC
        """
    )


def question_funnel_sql(spark):
    return spark.sql(
        """
        SELECT category,
               SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS views,
               SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
               CASE
                   WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) > 0
                   THEN ROUND(
                       CAST(SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS DOUBLE)
                       / SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END),
                       3
                   )
                   ELSE NULL
               END AS conversion
        FROM events
        GROUP BY category
        ORDER BY conversion DESC
        """
    )


def same_rows(left, right, columns) -> bool:
    def pack(frame):
        return sorted(tuple(row[c] for c in columns) for row in frame.collect())

    return pack(left) == pack(right)


def run_spark_sql(spark, revenue, funnel):
    """Вариант А пункта Max: те же вопросы 2 и 4 на Spark SQL."""
    print("\nвариант А. Spark SQL — вопросы 2 и 4")
    revenue_sql = question_revenue_sql(spark)
    funnel_sql = question_funnel_sql(spark)
    revenue_sql.show(truncate=False)
    funnel_sql.show(truncate=False)

    revenue_ok = same_rows(revenue, revenue_sql, ["category", "revenue", "orders"])
    funnel_ok = same_rows(funnel, funnel_sql, ["category", "views", "purchases", "conversion"])
    print(f"вопрос 2 совпал: {revenue_ok}")
    print(f"вопрос 4 совпал: {funnel_ok}")
    if not (revenue_ok and funnel_ok):
        raise SystemExit("Spark SQL разошёлся с DataFrame API")


def save_mart(revenue) -> None:
    # Десяток строк витрины: одна партиция, один csv. Для сырых событий так делать нельзя.
    (
        revenue.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(OUT_PATH)
    )
    files = sorted(os.listdir(OUT_PATH))
    print(f"\nвитрина {OUT_PATH}: {files}")


def main() -> None:
    spark = build_spark()
    try:
        raw = load_events(spark)
        print("схема:")
        raw.printSchema()
        df = clean(raw)
        question_counts(df)
        revenue = question_revenue(df)
        question_top_viewed(df)
        funnel = question_funnel(df)
        df.createOrReplaceTempView("events")
        run_spark_sql(spark, revenue, funnel)
        save_mart(revenue)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
