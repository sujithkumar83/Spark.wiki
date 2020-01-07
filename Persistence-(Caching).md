# Persistence (Caching) 

Spark RDDs are lazily evaluated, and sometimes we may wish to use the same RDD multiple times. If we do this naively, Spark will recompute the RDD and all of its dependencies each time we call an action on the RDD. This can be especially expensive for iterative algorithms, which look at the data many times. 

*Example 3-39. Double execution in Scala*

`val result = input.map(x => x*x) println(result.count()) `

`println(result.collect().mkString(“,”)`

To avoid computing an RDD multiple times, we can ask Spark to persist the data. When we ask Spark to persist an RDD, the nodes that compute the RDD store their partitions. If a node that has data persisted on it fails, Spark will recompute the lost partitions of the data when needed. We can also replicate our data on multiple nodes if we want to be able to handle node failure without slowdown. Spark has many levels of persistence to choose from based on what our goals are

*Example 3-40. persist() in Scala*

`val result = input.map(x => x * x)`

`result.persist(StorageLevel.DISK_ONLY) `

`println(result.count()) `

`println(result.collect().mkString(“,”)) `

Notice that we called persist() on the RDD before the first action. The persist() call on its own doesn’t force evaluation. If you attempt to cache too much data to fit in memory, Spark will automatically evict old partitions using a Least Recently Used (LRU) cache policy. For the memory-only storage levels, it will recompute these partitions the next time they are accessed, while for the memory-and-disk ones, it will write them out to disk. In either case, this means that you don’t have to worry about your job breaking if you ask Spark to cache too much data. However, caching unnecessary data can lead to eviction of useful data and more recomputation time. Finally, RDDs come with a method called unpersist() that lets you manually remove them from the cache

imgpersist