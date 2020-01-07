# Pair RDDs and Transformations

Spark provides special operations on RDDs containing key/value pairs. These RDDs are called pair RDDs. Pair RDDs are a useful building block in many programs, as they expose operations that allow you to act on each key in parallel or regroup data across the network.

*Example 4-2. Creating a pair RDD using the first word as the key in Scala *

`val pairs = lines.map(x => (x.split(” “)(0), x)) `

## Transformations on Pair RDDs

![Fig 5.1](https://github.com/sujithkumar83/Spark/blob/master/img/pairrddtrans.png)

# Aggregations 

When datasets are described in terms of key/value pairs, it is common to want to aggregate statistics across all elements with the same key. These operations return RDDs and thus are transformations rather than actions. reduceByKey() is quite similar to reduce(); both take a function and use it to combine values. reduceByKey() runs several parallel reduce operations, one for each key in the dataset, where each operation combines values that have the same key. Because datasets can have very large numbers of keys, reduceByKey() is not implemented as an action that returns a value to the user program. Instead, it returns a new RDD consisting of each key and the reduced value for that key. foldByKey() is quite similar to fold(); both use a zero value of the same type of the data in our RDD and combination function. As with fold(), the provided zero value for foldByKey() should have no impact when added with your combination function to another element. 

## Tuning the level of parallelism 

So far we have talked about how all of our transformations are distributed, but we have not really looked at how Spark decides how to split up the work. Every RDD has a fixed number of partitions that determine the degree of parallelism to use when executing operations on the RDD. When performing aggregations or grouping operations, we can ask Spark to use a specific number of partitions. Spark will always try to infer a sensible default value based on the size of your cluster, but in some cases you will want to tune the level of parallelism for better performance. 

*Example 4-16. reduceByKey() with custom parallelism in Scala*

`val data = Seq((“a”, 3), (“b”, 4), (“a”, 1)) `

`sc.parallelize(data).reduceByKey((x, y) => x + y)    // Default parallelism `

`sc.parallelize(data).reduceByKey((x, y) => x + y)    // Custom parallelism  `

Sometimes, we want to change the partitioning of an RDD outside the context of grouping and aggregation operations. For those cases, Spark provides the repartition() function, which shuffles the data across the network to create a new set of partitions. This is expensive.
Spark also has an optimized version of repartition() called coalesce() that allows avoiding data movement, but only if you are decreasing the number of RDD partitions. To know whether you can safely call coalesce(), you can check the size of the RDD using rdd.partitions.size() in Java/Scala


