# Financial Tick Processing Using Secondary Sorting

## System design
    ticks.csv -> HDFS -> input splits -> TickMapper --(TickKey, Tick)-->
    SymbolPartitioner -> sort + spill -> shuffle + merge -> SymbolGrouping
    -> TickReducer -> HDFS output

## Data structures
| Structure | Where | Why |
|---|---|---|
| TickKey (symbol, time, seq) | map output key | framework sorts by it; seq keeps same-second trades in file order |
| Tick (paise, qty as long) | map output value | compact binary, exact prices |
| Hash partitioning | partitioner | one stock goes to one reducer |
| Sorted runs + min-heap merge | shuffle | merges k runs in O(n log k) |
| Running totals | reducer | O(1) memory per stock |

## Run on Hadoop
    mkdir classes
    javac -cp "$(hadoop classpath)" -d classes TickSort.java
    jar -cf ticksort.jar -C classes .
    hdfs dfs -mkdir -p ticks/in
    hdfs dfs -put ticks.csv ticks/in
    hadoop jar ticksort.jar TickSort ticks/in ticks/out 2
    hdfs dfs -cat 'ticks/out/part-r-*'

## Expected results (worked by hand)
    INFY open 1500 close 1510 change 0.67% volume 300 vwap 1506.00
    TCS  open 3840 close 3850 change 0.26% volume 450 vwap 3846.11

## Web demo
Open tickloom.html in a browser. It simulates the pipeline in JavaScript; it does not connect to a cluster.

## Limits
One trading day per run. Same-second trades in different files have no guaranteed order.
Batch only; live feeds would need Kafka and Flink.

## Viva questions
- Why a composite key? Hadoop sorts keys, not values.
- Without the grouping comparator? Each distinct key gets its own reduce call.
- Why no combiner? Open and close depend on the order of all ticks.
