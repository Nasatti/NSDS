package it.polimi.nsds.spark.lab.friends;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

/**
 * Implement an iterative algorithm that implements the transitive closure of friends
 * (people that are friends of friends of ... of my friends).
 *
 * Set the value of the flag useCache to see the effects of caching.
 */
public class FriendsComputation {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "4_spark/lab/lab1/NSDS26_spark_lab1/";
        final String appName = useCache ? "FriendsCache" : "FriendsNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> fields = new ArrayList<>();
        fields.add(DataTypes.createStructField("person", DataTypes.StringType, false));
        fields.add(DataTypes.createStructField("friend", DataTypes.StringType, false));
        final StructType schema = DataTypes.createStructType(fields);

        final Dataset<Row> input = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(schema)
                .csv(filePath + "files/friends/friends.csv");

        // TODO

        /*
        if (useCache) {
            input.cache();
        }
        */

        Dataset<Row> allfriend = input;
        long countold = 0, countnew = allfriend.count();
        
        /*
        if (useCache) {
            allfriend.cache();
        }
        */

        System.out.println("--- TABELLA INIZIALE (input) ---");
        input.show();

        while(countold != countnew){
            countold = countnew;
            Dataset<Row> newFriends = allfriend.as("f1")
                    .join(allfriend.as("f2"), col("f1.friend").equalTo(col("f2.person")))
                    .select(col("f1.person"), col("f2.friend"));

            allfriend = allfriend.union(newFriends).distinct();

            /*
            if (useCache) {
            allfriend.cache();
            }
            */
            countnew = allfriend.count();
        }

        System.out.println("--- TABELLA FINALE (allfriend) ---");
        allfriend.show();


        spark.close();
    }
}
