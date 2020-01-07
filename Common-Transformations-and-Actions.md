# Basic RDD Transformations

## Element-wise transformations
The two most common transformations  are map() and filter(). 

* The map() transformation takes in a function and applies it to each element in the RDD with the result of the function being the new value of each element in the resulting RDD. 
* The filter() transformation takes in a function and returns an RDD that only has elements that pass the filter() function.

![Fig 3.1](https://github.com/sujithkumar83/Spark/blob/master/img/mapfilters.png)

We can use map() to do any number of things, from fetching the website associated with each URL in our collection to just squaring the numbers. It is useful to note that map()’s return type does not have to be the same as its input type, so if we had an RDD String and our map() function were to parse the strings and return a Double, our input RDD type would be RDD[String] and the resulting RDD type would be RDD[Double]. 

*Example: Scala squaring the values in an RDD*

`val input = sc.parallelize(List(1, 2, 3, 4))                                        `

`val result = input.map(x => x * x) println(result.collect().mkString(“,”))          `

Sometimes we want to produce multiple output elements for each input element. The operation to do this is called flatMap(). As with map(), the function we provide to flatMap() is called individually for each element in our input RDD. Instead of returning a single element, we return an iterator with our return values. Rather than producing an RDD of iterators, we get back an RDD that consists of the elements from all of the iterators. A simple usage of flatMap() is splitting up an input string into words, as shown

*Example 3-30. flatMap() in Scala, splitting lines into multiple words*

`val lines = sc.parallelize(List(“hello world”, “hi”)) `

`val words = lines.flatMap(line => line.split(” “)) words.first()  // returns “hello  `

You can think of flatMap() as “flattening” the iterators returned to it, so that instead of ending up with an RDD of lists we have an RDD of the elements in those lists.

![Fig 3.2](https://github.com/sujithkumar83/Spark/blob/master/img/mapflatmap.png)

# Pseudo set operations
RDDs support many of the operations of mathematical sets, such as union and intersection, even when the RDDs themselves are not properly sets. 

* RDD.distinct() transformation to produce a new RDD with only distinct items. distinct() is expensive, however, as it requires shuffling all the data over the network to ensure that we receive only one copy of each element.
* The simplest set operation is union(other), which gives back an RDD consisting of the data from both sources. 
* intersection(other) method returns only elements in both RDDs. intersection() also removes all duplicates (including duplicates from a single RDD) while running. While intersection() and union() are two similar concepts, the performance of intersection() is much worse since it requires a shuffle over the network to identify common elements. 
* The subtract(other) function takes in another RDD and returns an RDD that has only values present in the first RDD and not the second RDD. Like intersection(), it performs a shuffle. 
* The cartesian(other) transformation returns all possible pairs of (a, b) where a is in the source RDD and b is in the other RDD. Be warned, however, that the Cartesian product is very expensive for large RDDs.

![Fig 3.3](https://github.com/sujithkumar83/Spark/blob/master/img/RDDtrans.png)


# RDD Actions

The most common action on basic RDDs you will likely use is reduce(), which takes a function that operates on two elements of the type in your RDD and returns a new element of the same type.

*Example 3-33. reduce() in Scala*

`val sum = rdd.reduce((x, y) => x + y)                                                                                   `

Similar to reduce() is fold(), which also takes a function with the same signature as needed for reduce(), but in addition takes a “zero value” to be used for the initial call on each partition

Why fold() is useful?

It cannot be substituted when RDD is empty:

`val rdd = sc.emptyRDD[Int]`

`rdd.reduce(_ + _)`

`// java.lang.UnsupportedOperationException: empty collection at   `

`// org.apache.spark.rdd.RDD$$anonfun$reduce$$anonfun$apply$ ...`

`rdd.fold(0)(_ + _)`
`// Int = 0`

You can of course combine reduce with condition on isEmpty but it is rather ugly.

Some actions on RDDs return some or all of the data to our driver program in the form of a regular collection or value. The simplest and most common operation that returns data to our driver program is
* collect(), which returns the entire RDD’s contents. collect() is commonly used in unit tests where the entire contents of the RDD are expected to fit in memory, as that makes it easy to compare the value of our RDD with our expected result. collect() suffers from the restriction that all of your data must fit on a single machine, as it all needs to be copied to the driver. 
* take(n) returns n elements from the RDD and attempts to minimize the number of partitions it accesses, so it may represent a biased collection. It’s important to note that these operations do not return the elements in the order you might expect. These operations are useful for unit tests and quick debugging, but may introduce bottlenecks when you’re dealing with large amounts of data. 
* If there is an ordering defined on our data, we can also extract the top elements from an RDD using top(). top() will use the default ordering on the data, but we can supply our own comparison function to extract the top elements. 
* Sometimes we need a sample of our data in our driver program. The takeSample(withReplacement, num, seed) function allows us to take a sample of our data either with or without replacement. 

![Fig 3.4](https://github.com/sujithkumar83/Spark/blob/master/img/actions.png)



