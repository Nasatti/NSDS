package it.polimi.nsds.spark.lab.bank;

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
 * Bank example
 *
 * Input: csv files with list of deposits and withdrawals, having the following
 * schema ("person: String, account: String, amount: Int)
 *
 * Queries
 * Q1. Print the total amount of withdrawals for each person
 * Q2. Print the person with the maximum total amount of withdrawals
 * Q3. Print all the accounts with a negative balance
 * Q4. Print all accounts in descending order of balance
 *
 * The code exemplifies the use of SQL primitives.  By setting the useCache variable,
 * one can see the differences when enabling/disabling cache.
 */
public class Bank {
    // Set to true to enable cache, false to disable it
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        // Spark gira in locale usando 4 thread, altrimenti specificare master come primo argomento
        final String master = args.length > 0 ? args[0] : "local[4]";
        //cartella dove cercare file di input, altrimenti usa la cartella di default
        final String filePath = args.length > 1 ? args[1] : "4_spark/lab/lab1/NSDS26_spark_lab1/";
        final String appName = useCache ? "BankWithCache" : "BankNoCache";

        //crea SparkSession
        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        //silenzia log di Spark
        spark.sparkContext().setLogLevel("ERROR");

        //file non hanno header, quindi bisogna definire lo schema

        //crea schema per i file di input
        final List<StructField> mySchemaFields = new ArrayList<>();
        mySchemaFields.add(DataTypes.createStructField("person", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("account", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("amount", DataTypes.IntegerType, true));
        final StructType mySchema = DataTypes.createStructType(mySchemaFields);

        //legge i file di input
        final Dataset<Row> deposits = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/deposits.csv");

        final Dataset<Row> withdrawals = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/withdrawals.csv");

        //quando lo leggi, mettilo in cache(RAM) perche lo usiamo in più query
        if (useCache) {
            withdrawals.cache();
        }

        // Q1. Total amount of withdrawals for each person
        System.out.println("Total amount of withdrawals for each person");

        final Dataset<Row> sumWithdrawals = withdrawals
                .groupBy("person")
                .sum("amount")
                .select("person", "sum(amount)");

        if (useCache) {
            //metti in cache il risultato della query perche lo usiamo in più query
            sumWithdrawals.cache();
        }
        //AZIONE: mostra il risultato della query
        sumWithdrawals.show();

        // Q2. Person with the maximum total amount of withdrawals
        System.out.println("Person with the maximum total amount of withdrawals");

        final long maxTotal = sumWithdrawals
                //agg: è un groupBy con l'aggiunta di una funz di aggregazione(groupBY: "Mario" → [1, 4]) - agg: "Mario" → max([1, 4]) = 4
                .agg(max("sum(amount)"))
                //AZIONE: prendi il primo elemento del dataset e ottieni il valore della colonna
                .first()
                //estrae il valore della colonna 0 come long
                .getLong(0);

        //filtra il dataset(tenuto in cavhe) ottenendo righe che hanno valore = al max
        final Dataset<Row> maxWithdrawals = sumWithdrawals
                .filter(col("sum(amount)").equalTo(maxTotal));
        maxWithdrawals.show();

        // Q3 Accounts with negative balance
        System.out.println("Accounts with negative balance");

        final Dataset<Row> totWithdrawals = withdrawals
                .groupBy("account")
                //alias per non avere stesso nome
                .agg(sum("amount").alias("totWithdrawals"));

        final Dataset<Row> totDeposits = deposits
                .groupBy("account")
                .agg(sum("amount").alias("totDeposits"));

        if (useCache) {
            totWithdrawals.cache();
            totDeposits.cache();
        }

        //left join tra totWithdrawals e totDeposits, tenendo tutte le righe di totWithdrawals
        final Dataset<Row> negativeAccounts = totWithdrawals
                .join(totDeposits, totWithdrawals.col("account").equalTo(totDeposits.col("account")), "left_outer")
                //filtra le righe che hanno totDeposits null (cioè account non presente in deposits) oppure totWithdrawals > totDeposits
                .filter(totDeposits.col("totDeposits").isNull()
                        .or(totWithdrawals.col("totWithdrawals").gt(totDeposits.col("totDeposits"))))
                .select(totWithdrawals.col("account"));
        negativeAccounts.show();

        // Q4 Accounts in descending order of balance
        System.out.println("Accounts in descending order of balance");

        final Dataset<Row> accountsBalance = totDeposits
                //join totale
                .join(totWithdrawals, totDeposits.col("account").equalTo(totWithdrawals.col("account")), "full_outer")
                .select(
                    //COALESCE(A, B): Prendi A se non è null, altrimenti prendi B
                        coalesce(totDeposits.col("account"), totWithdrawals.col("account")).alias("account"),
                        coalesce(totDeposits.col("totDeposits"), lit(0))
                                .minus(coalesce(totWithdrawals.col("totWithdrawals"), lit(0)))
                                .alias("balance")
                )
                //ordine
                .orderBy(col("balance").desc());
        accountsBalance.show();

        spark.close();
    }
}