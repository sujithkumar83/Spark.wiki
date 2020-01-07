# Accumulators

One of the most common uses of accumulators is to count events that occur during job execution for debugging purposes. 

To summarize, accumulators work as follows:
 
* We create them in the driver by calling the SparkContext.accumulator(initialValue) method, which produces an accumulator holding an initial value. The return type is an org.apache.spark.Accumulator[T] object, where T is the type of initialValue. 
* Worker code in Spark closures can add to the accumulator with its += method (or add in Java). 
* The driver program can call the value property on the accumulator to access its value (or call value() and setValue() in Java). 

Note that tasks on worker nodes cannot access the accumulator’s value() — from the point of view of these tasks, accumulators are write-only variables. This allows accumulators to be implemented efficiently, without having to communicate every update. 

# Broadcast Variables 

Broadcast variables allow Spark developers to keep a secured read-only variable cached on different nodes, rather than merely shipping a copy of it with the needed tasks. Broadcast variables are supposed to be read-only. Before launching the computation, Spark sends it to each node concerned by related task. After that each node caches it locally in serialized form. Now before executing each of its planned tasks, instead of getting values from the driver, it retrieves them locally from the cache. So broadcasting doesn’t really mean that given object is not transmitted across the network at all. But with the difference to “normal” variables, broadcast ones are always read-only and they can be sent only once. Broadcast variables should then be used when different tasks operate on the same data.

Broadcast variable’s value can be accessed by calling the value method.