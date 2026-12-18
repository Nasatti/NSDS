# Cheatsheet Apache Spark (NSDS)

## 0. Guida Rapida: Cosa Usare

### DataFrame (Spark SQL / Structured Streaming) vs RDD
- **Spark SQL (Batch) & Structured Streaming** usano entrambi `Dataset<Row>` (DataFrame) tramite `SparkSession` (**90% dell'esame**):
  - Usa **DataFrame** quando i dati hanno **colonne** (CSV, tabelle, stream `rate`), oppure quando devi fare `groupBy`, `sum`, `max`, `count`, `join`, `orderBy`, `limit` o **finestre temporali (`window`)** in streaming.
- **RDD (`JavaRDD<T>`)** tramite `JavaSparkContext` (**10% dell'esame**):
  - Usa **RDD** solo su **testo libero** senza colonne (es. `WordCount` con `flatMap`) oppure per **trasformazioni numeriche/iterative** su liste di numeri o tuple (es. `InvestmentSimulator` o quando lo starter fornisce già un `JavaRDD`).

### Lettura Dati: Schema Manuale vs Automatico vs Streaming
- **Schema Manuale (`StructType` + `header = false`):** quando il CSV **non** ha la riga di intestazione (altrimenti Spark chiama le colonne `_c0, _c1...` e legge i numeri come `String`).
- **Schema Automatico (`header = true` + `inferSchema = true`):** quando il CSV **ha** la riga di intestazione nella prima riga.
- **Sorgenti Streaming (`spark.readStream()`):** quando la traccia parla di *stream*, *eventi continui* o *finestre temporali*:
  - `.format("rate")`: genera `(timestamp, value)` per simulare un flusso temporale.
  - `.format("socket")`: legge righe di testo da TCP (`localhost:9999`).

---

## 1. Import essenziali
```java
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;
import org.apache.spark.sql.types.*;
import static org.apache.spark.sql.functions.*; // col, sum, max, count, window, desc, lit, coalesce, when

// Solo se si usano RDD (es. JavaRDD, Tuple2):
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import scala.Tuple2;
```

---

## 2. Setup: `SparkSession` (SQL & Streaming) vs `JavaSparkContext` (RDD)
```java
// SPARK SQL & STRUCTURED STREAMING (maggior parte degli esercizi)
SparkSession spark = SparkSession.builder()
        .master("local[4]")          // oppure "local[8]"
        .appName("MySparkApp")
        .getOrCreate();
spark.sparkContext().setLogLevel("ERROR");

// ... query ...
spark.close();

// SOLO PER RDD PURI (es. WordCount, InvestmentSimulator)
SparkConf conf = new SparkConf().setMaster("local[4]").setAppName("MyRDDApp");
JavaSparkContext sc = new JavaSparkContext(conf);
sc.setLogLevel("ERROR");

// Conversione da DataFrame a RDD:
// JavaRDD<Integer> rdd = df.toJavaRDD().map(r -> r.getInt(2));
```

---

## 3. Lettura dati (Batch CSV e Stream)

### A. CSV con schema manuale (`StructType`)
```java
List<StructField> fields = new ArrayList<>();
fields.add(DataTypes.createStructField("person", DataTypes.StringType, true));  // true = nullable
fields.add(DataTypes.createStructField("account", DataTypes.StringType, true));
fields.add(DataTypes.createStructField("amount", DataTypes.IntegerType, true)); // o DoubleType
StructType schema = DataTypes.createStructType(fields);

Dataset<Row> df = spark.read()
        .option("header", "false")   // "true" se ha la riga di intestazione
        .option("delimiter", ",")    // oppure ";"
        .schema(schema)
        .csv("path/file.csv");
```

### B. CSV con intestazione e schema automatico (`inferSchema`)
```java
Dataset<Row> df = spark.read()
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("input/products.csv");
```

### C. Sorgenti Streaming (`rate` o `socket`)
```java
// Rate source (genera colonne: timestamp, value)
Dataset<Row> stream = spark.readStream()
        .format("rate")
        .option("rowsPerSecond", 5)
        .load();

// Socket source (genera colonna: value)
Dataset<Row> lines = spark.readStream()
        .format("socket")
        .option("host", "localhost")
        .option("port", 9999)
        .load();
```

---

## 4. Operazioni DataFrame (`Dataset<Row>`)

### Selezione, colonne calcolate, rinomina, ordinamento
```java
df.select("col1", "col2");                                   // proiezione
df.withColumn("total", col("price").multiply(col("qty")));   // nuova colonna (o sovrascrive)
df.withColumn("diff", col("a").minus(col("b")));             // plus, minus, multiply, divide, mod
df.withColumnRenamed("oldName", "newName");                  // rinomina colonna
df.drop("colUnwanted");                                      // elimina colonna
df.distinct();                                               // rimuove duplicati
df.orderBy(col("total").desc());                             // ordina decrescente (.asc() per crescente)
df.limit(5);                                                 // top 5
```

### Filtri (`filter`) e gestione `NULL`
```java
df.filter(col("amount").gt(100));                            // > 100 (lt <, geq >=, leq <=, equalTo ==, notEqual !=)
df.filter(col("a").gt(0).and(col("b").lt(50)));              // AND / OR (.or(...))
df.filter(col("dep").isNull());                              // controlla NULL (dopo left_outer / full_outer join)
coalesce(col("dep"), lit(0));                                // sostituisce NULL con 0
```

### Raggruppamenti e Aggregazioni (`groupBy` + `agg`)
- **`groupBy("colonna")`**: da solo **non calcola nulla** (non restituisce nemmeno un DataFrame, ma un `RelationalGroupedDataset`). Serve solo a dire: *"dividi le righe in scatole/gruppi che hanno lo stesso valore in questa colonna"*.
- **`agg(...)`**: dice **cosa calcolare** dentro ogni gruppo (`sum`, `max`, `min`, `avg`, `count`) e restituisce di nuovo un `Dataset<Row>` (DataFrame). Può essere chiamato:
  1. **Dopo `groupBy(...)`**: calcola un risultato **per ogni gruppo** (es. totale prelievi *per ogni persona*).
  2. **Direttamente su `df.agg(...)` (senza `groupBy`)**: calcola un **unico risultato globale** su tutta la tabella (es. il massimo assoluto di tutta la tabella in Q2 di `Bank`).

```java
// 1. Forma breve dopo groupBy (genera colonne tipo "sum(amount)", "avg(temp)")
df.groupBy("person").sum("amount");

// 2. Forma con .agg() dopo groupBy (CONSIGLIATA: puoi usare .alias() e fare più calcoli insieme!)
df.groupBy("region")
  .agg(
      sum("population").alias("totalPop"),
      count("id").alias("numCities"),
      max("population").alias("maxPop")
  );

// 3. .agg() SENZA groupBy (aggregazione globale su tutta la tabella -> 1 sola riga!)
df.agg(max("totalPop"));
```

### Join (Batch-Batch e Stream-Static) e Union
```java
// Join quando la colonna ha lo STESSO nome (non duplica la colonna)
df1.join(df2, "ProductID");

// Join con nomi diversi o tipo specifico ("inner", "left_outer", "full_outer")
df1.join(df2, df1.col("Product").equalTo(df2.col("ProductID")), "inner");

// Self-join o disambiguazione colonne usando .as("alias")
closure.as("c").join(input.as("i"), col("c.friend").equalTo(col("i.person")))
       .select(col("c.person"), col("i.friend"));

// Unione di due DataFrame con stesso schema (es. chiusura transitiva)
df1.union(df2).distinct();
```

### Tutte le AZIONI (quelle che avviano davvero il calcolo) e Caching
*(Tutto il resto — `select`, `filter`, `groupBy`, `agg`, `join`, `orderBy`, `withColumn`, `map` — è una **Trasformazione lazy**).*

| Dove si usa | Metodo (Azione) | Cosa restituisce | Quando la usi all'esame |
| :--- | :--- | :--- | :--- |
| **DataFrame (Batch)** | **`df.show()`** | `void` (stampa tabella) | Alla fine di quasi tutte le query batch (Q1, Q2...) |
| **DataFrame (Batch)** | **`df.count()`** | `long` (numero righe) | Nei cicli `while` su DataFrame (`FriendsComputation`) per capire quando fermarsi |
| **DataFrame (Batch)** | **`df.first()`** | `Row` (la prima riga) | Per estrarre un singolo numero in Java (es. `.first().getLong(0)` in Q2 di `Bank`) |
| **Streaming** | **`writeStream()...start()`** | `StreamingQuery` | Alla fine di ogni query di Structured Streaming |
| **RDD (`JavaRDD`)** | **`rdd.collect()`** | `List<T>` | Per portare i risultati di un RDD al driver e stamparli (`WordCount`) |
| **RDD (`JavaRDD`)** | **`rdd.sum()` / `rdd.reduce(...)`** | `double` / `T` | Nei cicli `while` su RDD (`InvestmentSimulator` e Q3 di `Cities.java`) |

```java
df.show();                                                   // stampa tabella su console (azione)
long n = df.count();                                         // conta righe (azione)
long maxVal = df.agg(max("tot")).first().getLong(0);         // estrae singolo numero (getInt/getDouble/getLong)

df.cache();                                                  // fondamentale se df è usato in 2+ query o in un while
df.unpersist();                                              // libera la RAM nei cicli while
```

---

## 5. Operazioni RDD (`JavaRDD<T>` / `JavaPairRDD<K, V>`)
```java
JavaRDD<String> lines = sc.textFile("file.txt");
JavaRDD<String> words = lines.flatMap(l -> Arrays.asList(l.split(" ")).iterator());
JavaRDD<Integer> nums = lines.map(s -> Integer.parseInt(s));

// Coppie <K, V> e riduzione per chiave
JavaPairRDD<String, Integer> pairs = words.mapToPair(w -> new Tuple2<>(w, 1));
JavaPairRDD<String, Integer> counts = pairs.reduceByKey((a, b) -> a + b);

// Somma numerica totale (Azione)
double total = nums.mapToDouble(x -> x).sum();
List<Tuple2<String, Integer>> result = counts.collect();
```

---

## 6. Structured Streaming (Finestre, Watermark, Output)
```java
// Opzionale: withWatermark se ci sono dati fuori ordine su event-time
Dataset<Row> windowed = stream
        .withWatermark("timestamp", "1 hour")
        .join(staticDf, stream.col("value").equalTo(staticDf.col("id"))) // stream-static join
        .groupBy(
                functions.window(col("timestamp"), "30 seconds", "5 seconds"), // size, slide
                col("region")
        )
        .agg(count("*").alias("numBookings")); // oppure sum("Quantity")

// Avvio della query streaming
StreamingQuery query = windowed.writeStream()
        .outputMode("update")     // "update" (righe cambiate), "complete" (tutta la tabella), "append" (solo nuove righe)
        .format("console")
        .start();

query.awaitTermination();         // obbligatorio alla fine del main
```
- **Nota importante su `.withColumn("value", ...)` + `.join(...)`:** dopo un `.withColumn("value", ...)`, dentro il `.join(...)` usa sempre `col("value")` (e **non** `inStream.col("value")`, altrimenti punta alla vecchia colonna sovrascritta e lancia `AnalysisException`).
- **Nota su `.orderBy(...)` in Streaming:** sugli stream `.orderBy(...)` è permesso **solo** con `.outputMode("complete")`, mai con `"update"`.
- **Nota su `window(col("timestamp"), "30 seconds", "5 seconds")`:**
  - 1° parametro (`"30 seconds"`): larghezza della finestra (`windowDuration`).
  - 2° parametro (`"5 seconds"`): ogni quanto si apre una nuova finestra (`slideDuration`).

---

## 7. Esercizi Completi Commentati (Lab 1 + Eval Lab 2022 + Eval Lab 2025)

### Esercizio 1 (Lab 1) — `Bank.java` (GroupBy, Max, Left Outer Join, Full Outer Join + Coalesce)
```java
// Q1: Totale prelievi per persona (in cache perché riusato in Q2)
Dataset<Row> sumWithdrawals = withdrawals
        .groupBy("person")
        .sum("amount")
        .select("person", "sum(amount)");
sumWithdrawals.cache();
sumWithdrawals.show();

// Q2: Persona con il massimo totale di prelievi
long maxTotal = sumWithdrawals.agg(max("sum(amount)")).first().getLong(0);
Dataset<Row> maxWithdrawals = sumWithdrawals.filter(col("sum(amount)").equalTo(maxTotal));
maxWithdrawals.show();

// Q3: Conti con saldo negativo (prelievi > depositi, oppure solo prelievi e zero depositi -> NULL)
Dataset<Row> totWithdrawals = withdrawals.groupBy("account").agg(sum("amount").alias("totWithdrawals"));
Dataset<Row> totDeposits = deposits.groupBy("account").agg(sum("amount").alias("totDeposits"));
totWithdrawals.cache();
totDeposits.cache();

Dataset<Row> negativeAccounts = totWithdrawals
        .join(totDeposits, totWithdrawals.col("account").equalTo(totDeposits.col("account")), "left_outer")
        .filter(totDeposits.col("totDeposits").isNull()
                .or(totWithdrawals.col("totWithdrawals").gt(totDeposits.col("totDeposits"))))
        .select(totWithdrawals.col("account"));
negativeAccounts.show();

// Q4: Tutti i conti in ordine decrescente di saldo (depositi - prelievi)
// full_outer tiene sia conti con soli depositi sia conti con soli prelievi; coalesce(..., lit(0)) trasforma NULL in 0
Dataset<Row> accountsBalance = totDeposits
        .join(totWithdrawals, totDeposits.col("account").equalTo(totWithdrawals.col("account")), "full_outer")
        .select(
                coalesce(totDeposits.col("account"), totWithdrawals.col("account")).alias("account"),
                coalesce(totDeposits.col("totDeposits"), lit(0))
                        .minus(coalesce(totWithdrawals.col("totWithdrawals"), lit(0)))
                        .alias("balance")
        )
        .orderBy(col("balance").desc());
accountsBalance.show();
```

---

### Esercizio 2 (Lab 1) — `FriendsComputation.java` (Ciclo Iterativo / Chiusura Transitiva su DataFrame)
```java
Dataset<Row> allFriends = input;
allFriends.cache();
long oldCount = 0;
long newCount = allFriends.count();

// Continua finché scopre nuove amicizie indirette
while (oldCount != newCount) {
    oldCount = newCount;

    // Self-join: se f1.friend == f2.person, allora f1.person è amico (indiretto) di f2.friend
    Dataset<Row> discovered = allFriends.as("f1")
            .join(allFriends.as("f2"), col("f1.friend").equalTo(col("f2.person")))
            .select(col("f1.person"), col("f2.friend"));

    allFriends = allFriends.union(discovered).distinct();
    allFriends.cache();
    newCount = allFriends.count(); // Azione che fa eseguire il giro a Spark
}
allFriends.show();
```

---

### Esercizio 3 (Lab 1) — `EventEnrichment.java` (Stream-Static Join + Finestra Temporale)
```java
// Stream "rate" (colonne: timestamp, value) unito al CSV statico productsClassification (product, classification)
Dataset<Row> enrichedCounts = inStream
        .withColumn("value", col("value").mod(10)) // fa ciclare value tra 0 e 9
        .join(productsClassification, col("value").equalTo(productsClassification.col("product")))
        .groupBy(
                window(col("timestamp"), "30 seconds", "5 seconds"),
                col("classification")
        )
        .count();

StreamingQuery query = enrichedCounts.writeStream()
        .outputMode("update")
        .format("console")
        .start();
query.awaitTermination();
```

---

### Eval Lab 2022 — `Cities.java` (Batch Join + Cache + Ciclo RDD + Stream Window)
```java
// Unisce citiesPopulation (id, city, population) e citiesRegions (city, region) e mette in cache per Q1, Q2, Q4
Dataset<Row> joined = citiesPopulation
        .join(citiesRegions, citiesPopulation.col("city").equalTo(citiesRegions.col("city")));
joined.cache();

// Q1: Popolazione totale per regione
Dataset<Row> q1 = joined.groupBy("region").sum("population");
q1.show();

// Q2: Numero di città e popolazione della città più popolosa per ogni regione
Dataset<Row> q2 = joined.groupBy("region")
        .agg(count("id").alias("numCities"), max("population").alias("maxPop"));
q2.show();

// Q3: Evoluzione anno per anno su JavaRDD<Integer> (+1% se >1000, -1% se <1000) fino a superare 100M
JavaRDD<Integer> population = citiesPopulation.toJavaRDD().map(r -> r.getInt(2));
population.cache();
long totalPop = population.mapToDouble(x -> x).sum().longValue();
int year = 0;
while (totalPop <= 100_000_000L) {
    year++;
    JavaRDD<Integer> oldPop = population;
    population = population.map(p -> p > 1000 ? (int) Math.round(p * 1.01)
                                   : (p < 1000 ? (int) Math.round(p * 0.99) : p));
    population.cache();
    totalPop = population.mapToDouble(x -> x).sum().longValue();
    oldPop.unpersist();
    System.out.println("Year: " + year + ", total population: " + totalPop);
}

// Q4: Prenotazioni totali per regione in finestra di 30s con slide 5s
StreamingQuery q4 = bookings
        .join(joined, bookings.col("value").equalTo(joined.col("id")))
        .groupBy(window(col("timestamp"), "30 seconds", "5 seconds"), col("region"))
        .count()
        .writeStream().outputMode("update").format("console").start();
q4.awaitTermination();
```

---

### Eval Lab 2025 — `ProductAnalyticsXX.java` (Top-K + Cache + Revenue + Stream Difference)
```java
// Q1: Top 5 prodotti più acquistati per totalQuantity (in cache perché usato in Q2, Q3, Q4)
Dataset<Row> topProducts = historicalPurchases
        .groupBy("ProductID")
        .agg(sum("Quantity").alias("totalQuantity"))
        .orderBy(col("totalQuantity").desc())
        .limit(5);
topProducts.cache();
topProducts.show();

// Q2: totalRevenue = Price * totalQuantity per ogni top product
Dataset<Row> revenue = topProducts
        .join(products, "ProductID")
        .withColumn("totalRevenue", col("Price").multiply(col("totalQuantity")))
        .select("Category", "ProductID", "totalRevenue");
revenue.show();

// Q3: Unità acquistate nello stream per ogni top product in finestra 15s, slide 5s
Dataset<Row> windowed = purchasesStream
        .join(topProducts, purchasesStream.col("Product").equalTo(topProducts.col("ProductID")))
        .groupBy(
                window(col("timestamp"), "15 seconds", "5 seconds"),
                col("Product"),
                col("totalQuantity")
        )
        .agg(sum("Quantity").alias("streamQuantity"));

// Q4: Differenza tra totalQuantity storica e streamQuantity nella finestra
Dataset<Row> diff = windowed
        .withColumn("difference", col("totalQuantity").minus(col("streamQuantity")))
        .select("window", "Product", "totalQuantity", "streamQuantity", "difference");

StreamingQuery query = diff.writeStream()
        .outputMode("update")
        .format("console")
        .start();
query.awaitTermination();
```
