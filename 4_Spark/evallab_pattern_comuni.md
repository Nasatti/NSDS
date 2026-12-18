# Pattern Comuni negli Eval Lab Spark (2022 vs 2025)

Confronto diretto tra i due temi d'esame presenti nel repository:
- **Eval Lab 2022**: `Cities.java` (`4_spark/lab/lab1/NSDS26_spark_lab1/src/main/java/it/polimi/nsds/spark/lab/cities/Cities.java`)
- **Eval Lab 2025**: `ProductAnalytics.java` (`4_spark/lab/lab2_solutions/NSDS26_spark_lab2_solutions/src/main/java/it/polimi/nsds/eval/ProductAnalytics.java`)

---

## 1. Cosa hanno in comune i due Eval Lab

| Aspetto | Eval Lab 2022 (`Cities`) | Eval Lab 2025 (`ProductAnalytics`) | Cosa aspettarsi all'esame |
| :--- | :--- | :--- | :--- |
| **Struttura input** | 2 CSV statici (`cities_population`, `cities_regions`) + 1 stream `rate` (`bookings`) | 2 CSV statici (`products`, `historicalPurchases`) + 1 stream `rate` (`purchasesStream`) | **2 dataset statici CSV + 1 stream sintetico `rate`** già configurati nello scheletro |
| **Setup Spark** | `SparkSession`, `setLogLevel("ERROR")` | `SparkSession`, `setLogLevel("ERROR")` | Già pronto nel template iniziale |
| **Q1 / Q2 (Batch)** | Join statico + `groupBy("region")` con `sum`, `count`, `max` | `groupBy("ProductID")` + `sum` + `orderBy(desc(...)).limit(5)` + join statico per calcolare `Price * totalQuantity` | **Aggregazioni batch** (`groupBy` + `agg(sum, count, max)`), eventuale `orderBy`/`limit`, join tra i due statici |
| **Caching** | `citiesPopulation.cache()`, `citiesRegions.cache()`, `cities.cache()`, `population.cache()` | `totalPurchases.cache()`, `topProducts.cache()` | **Obbligatorio cachare i Dataset/RDD riutilizzati** più volte (in entrambi i testi è esplicitamente valutato: *"limit unnecessary recomputations"*) |
| **Stream + Statico** | `bookings.join(cities, col("value").equalTo(cities.col("id")))` | `purchasesStream.join(topProducts, col("ProductID").equalTo(col("Product")))` | **Stream-Static Join** tra lo stream `rate` e un Dataset statico calcolato prima |
| **Finestra temporale** | `window(col("timestamp"), "30 seconds", "5 seconds")` | `window(col("timestamp"), "15 seconds", "5 seconds")` | **Sliding window** su `col("timestamp")` dentro `groupBy(window(...), chiave)` |
| **Output streaming** | `.outputMode("update").format("console").option("truncate", "false").start()` | `.outputMode("update").format("console").option("truncate", "false").start()` | **`outputMode("update")`** su console con `truncate=false` (per mostrare solo le righe cambiate) |
| **Attesa terminazione** | `q4.awaitTermination()` (1 stream) | `spark.streams().awaitAnyTermination()` (2 stream: Q3 e Q4) | `awaitTermination()` se c'è 1 stream, `spark.streams().awaitAnyTermination()` se ci sono **2+ stream** |

---

## 2. Le principali differenze (da tenere a mente)

1. **RDD iterativo vs solo DataFrame/Streaming**:
   - Nel 2022 (`Cities` Q3) c'era un **ciclo `while` iterativo su `JavaRDD<Long>`** (`toJavaRDD().map(...)`, `cache()`, `reduce(...)`).
   - Nel 2025 (`ProductAnalytics`) tutte e 4 le query sono in **Spark SQL + Structured Streaming** (con `withWatermark("timestamp", "30 seconds")` in Q3 e due stream in parallelo in Q3 e Q4).
2. **Schema CSV**:
   - Nel 2022 lo schema è definito a mano con `StructType` + `.option("delimiter", ";")`.
   - Nel 2025 usa `.option("header", "true").option("inferSchema", "true")`.
3. **Watermark**:
   - Presente nel 2025 (`.withWatermark("timestamp", "30 seconds")` prima del `groupBy` a finestre) per consentire la pulizia dello stato delle finestre vecchie.

---

## 3. Snippet pronti da ricordare per domani

### A. Caching corretto (Batch & Iterativo)
- Cacha **solo** i `Dataset<Row>` o `JavaRDD<T>` usati più di una volta (es. dopo `groupBy` / `join` riusati in query successive, o dentro un ciclo `while` ad ogni iterazione).
- **Non** chiamare `.cache()` su un `Dataset` streaming (non è supportato).

### B. Stream-Static Join + Finestra + Console Update
```java
Dataset<Row> result = streamDf
        .withWatermark("timestamp", "30 seconds")
        .join(staticDf, streamDf.col("keyStream").equalTo(staticDf.col("keyStatic")))
        .groupBy(
                window(col("timestamp"), "15 seconds", "5 seconds"),
                col("keyStream")
        )
        .agg(sum("Quantity").alias("streamQuantity"));

StreamingQuery q = result.writeStream()
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .start();

// Con 1 solo stream: q.awaitTermination();
// Con 2+ stream:     spark.streams().awaitAnyTermination();
```

### C. Passaggio DataFrame -> JavaRDD per cicli iterativi (pattern `Cities` Q3)
```java
JavaRDD<Long> rdd = df.toJavaRDD().map(r -> (long) r.getInt(2));
rdd.cache();
long total = rdd.reduce((a, b) -> a + b);

while (total < threshold) {
    rdd = rdd.map(v -> /* trasformazione */ v);
    rdd.cache();
    total = rdd.reduce((a, b) -> a + b);
}
```

---

## 4. Checklist pre-consegna (regole standard eval lab)

- [ ] Rinominare file e classe `...XX.java` con il numero del proprio gruppo.
- [ ] Compilare il commento in cima al file con numero del gruppo e nomi dei membri.
- [ ] Ripristinare i path originali relativi (`"input/..."` o `"files/..."`) se modificati per test locali.
- [ ] Verificare che i nomi delle colonne in output (`alias(...)`) corrispondano esattamente a quelli richiesti nelle slide.
- [ ] Controllare di non aver lasciato `awaitTermination()` bloccante prima di un secondo stream.
