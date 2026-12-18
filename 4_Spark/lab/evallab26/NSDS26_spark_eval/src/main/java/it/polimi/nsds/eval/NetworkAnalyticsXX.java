package it.polimi.nsds.eval;

/*
 * Group XX
 * Members:
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;
import static org.apache.spark.sql.functions.*;

public class NetworkAnalyticsXX {

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .config("spark.sql.shuffle.partitions", "4")
                .master("local[4]")
                .appName("NetworkAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> links = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/links.csv");
        // Origin, Destination

        Dataset<Row> stations = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("input/stations.csv");
        // StationID, Line

        // Streaming source: entriesStream
        Dataset<Row> entriesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to station IDs and numbers of passengers
        entriesStream = entriesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(3), lit("S02"))
                                .when(col("value").mod(10).equalTo(3), lit("S03"))
                                .when(col("value").mod(10).equalTo(4), lit("S06"))
                                .when(col("value").mod(10).equalTo(5), lit("S09"))
                                .when(col("value").mod(10).equalTo(6), lit("S10"))
                                .when(col("value").mod(10).equalTo(7), lit("S12"))
                                .when(col("value").mod(10).equalTo(8), lit("S16"))
                                .otherwise(lit("S19"))
                                .alias("StationID"),
                        (col("value").mod(5).plus(1)).alias("Passengers")       // 1-5 passengers
                );

        // Source station for the computation of the hops
        final String source = "S00";

        // ==========================================
        // Q1: Hops from the source station
        // ==========================================

        final Dataset<Row> baseLinks = links.cache();

        Dataset<Row> nexthops = baseLinks
                .filter(col("Origin").equalTo(source))
                .select(col("Destination").as("StationID"))
                .distinct()
                .withColumn("hops", lit(1L));

        long iteration = 1;
        while (true) {
            iteration++;
            System.out.println("This is iteration " + iteration);

            links.cache();
            long oldCount = links.count();

            Dataset<Row> newHops = links.alias("hops1")
                    .join(baseLinks.alias("hops2"), col("hops1.Destination").equalTo(col("hops2.Origin")))
                    .select(col("hops1.Origin").as("Origin"), col("hops2.Destination").as("Destination"))
                    .distinct();

            Dataset<Row> hops = links.union(newHops).distinct();
            hops.cache();

            Dataset<Row> newStations = hops
                    .filter(col("Origin").equalTo(source))
                    .select(col("Destination").as("StationID"))
                    .distinct()
                    .join(nexthops, "StationID", "left_anti")
                    .withColumn("hops", lit(iteration));

            nexthops = nexthops.union(newStations);

            long newCount = hops.count();

            links.unpersist();
            links = hops;

            if (oldCount == newCount) {
                break;
            }
        }
        nexthops.show();

        baseLinks.unpersist();
        nexthops.cache();

        //links.filter(col("Origin").equalTo(source)).show();
        long countFromSource = links.filter(col("Origin").equalTo(source)).count();

        System.out.println("Number of hops from source " + countFromSource);
        // ==========================================
        // Q2: Total and unreachable stations per line
        // ==========================================

        Dataset<Row> lineStats = stations.join(nexthops, "StationID", "left")
                .groupBy("Line")
                .agg(count(lit(1)).alias("totalStations"),
                        count(when(col("hops").isNull(), lit(1))).alias("unreachableStations"))
                .select("Line", "totalStations", "unreachableStations");
        lineStats.orderBy("Line").show();
        // ==========================================
        // Q3: Streaming window for hop distances
        // ==========================================

        Dataset<Row> windowed = entriesStream
                .join(nexthops, "StationID")
                .groupBy(
                        window(col("timestamp"), "20 seconds", "5 seconds"),
                        col("hops")
                )
                .agg(sum(col("Passengers")).alias("passengers"))
                .select("window", "hops", "passengers");

        StreamingQuery query = windowed.writeStream()
                .outputMode("update")
                .format("console")
                .start();


        // ==========================================
        // Q4: Average passengers per station
        // ==========================================

        Dataset<Row> stationsPerHop = nexthops
                .groupBy("hops")
                .agg(count("StationID").alias("numStations"));

        Dataset<Row> avgPassengers = windowed
                .join(stationsPerHop, "hops")
                .withColumn("avgPassengers", col("passengers").divide(col("numStations")))
                .select("window", "hops", "passengers", "numStations", "avgPassengers");

        avgPassengers.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        try {
            spark.streams().awaitAnyTermination();
        } catch (StreamingQueryException e) {
            throw new RuntimeException(e);
        }
    }
}