package it.polimi.nsds.eval;

/*
 * ProductAnalyticsSolution
 * Complete solution for the Spark evaluation exercise
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;

import static org.apache.spark.sql.functions.*;

public class ProductAnalytics {

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .master("local[8]")
                .appName("ProductAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> products = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/products.csv");
        // ProductID, Category, Price

        Dataset<Row> historicalPurchases = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/historicalPurchases.csv");
        // ProductID, Quantity

        // Streaming source: purchasesStream
        Dataset<Row> purchasesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to product IDs and quantities
        purchasesStream = purchasesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(2), lit("P0582"))
                                .when(col("value").mod(10).lt(3), lit("P0112"))
                                .when(col("value").mod(10).lt(5), lit("P0536"))
                                .when(col("value").mod(10).equalTo(6), lit("P0742"))
                                .when(col("value").mod(10).equalTo(8), lit("P0027"))
                                .otherwise(lit("P00" + Math.random() % 100))
                                .alias("Product"),
                        (col("value").mod(5).plus(1)).alias("Quantity")       // 1–5 units
                );

        // ============================================================
        // Q1: Top 5 most purchased products
        // ============================================================

        Dataset<Row> totalPurchases = historicalPurchases
                .groupBy("ProductID")
                .agg(sum("Quantity").alias("totalQuantity"));

        totalPurchases.cache();

        Dataset<Row> topProducts = totalPurchases
                .orderBy(desc("totalQuantity"))
                .limit(5);

        topProducts.cache();

        topProducts.show(false);

        // ============================================================
        // Q2: Revenue per (Category, TopProduct)
        // ============================================================

        Dataset<Row> revenue =
                topProducts.join(products, "ProductID")
                        .select(
                                col("ProductID"),
                                col("Category"),
                                (col("Price").multiply(col("totalQuantity"))).alias("revenue"))
                        .groupBy("Category", "ProductID")
                        .agg(sum("revenue").alias("totalRevenue"));

        revenue.show(false);

        // ============================================================
        // Q3: Streaming window for products
        // ============================================================

        // Window 15s, slide 5s
        Dataset<Row> windowed = purchasesStream
                .withWatermark("timestamp", "30 seconds")
                .join(topProducts,
                        col("ProductID").equalTo(col("Product")))
                .groupBy(
                        window(col("timestamp"), "15 seconds", "5 seconds"),
                        col("Product"))
                .agg(sum("Quantity").alias("streamQuantity"));

        // ============================================================
        // Q4: Difference historical vs streaming
        // ============================================================

        Dataset<Row> diff =
                windowed.join(totalPurchases,
                                col("Product").equalTo(col("ProductID")))
                        .select(
                                col("window"),
                                col("Product"),
                                col("totalQuantity"),
                                col("streamQuantity"),
                                col("totalQuantity").minus(col("streamQuantity")).alias("difference")
                        );

        // ============================================================
        // Streaming output
        // ============================================================

        windowed.writeStream()
                .outputMode("update")   // only output changed rows
                .format("console")
                .option("truncate", "false")
                .start();

        diff.writeStream()
                .outputMode("update")   // only output changed rows
                .format("console")
                .option("truncate", "false")
                .start();

        spark.streams().awaitAnyTermination();
    }
}
