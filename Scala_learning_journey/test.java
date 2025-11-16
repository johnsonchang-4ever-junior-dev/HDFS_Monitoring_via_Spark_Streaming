
val sc = spark.sparkContext 
val numbersRDD = sc.parallelize(Seq(1, 2, 3, 4, 5))
val squaredNumbersRDD = numbersRDD.map(x => x * x)
//Parent RDD: numbersRDD
//Derived RDD: squaredNumbersRDD
//Transformation: map to turn into duplicate number， return rdd: [1, 4, 9, 16, 25]
println("Squared Numbers (map): " + squaredNumbersRDD.collect().mkString(", ")) 
// use collect to triger the action
// return string with ',' separator
val evenNumbersRDD = numbersRDD.filter(x => x % 2 == 0)
//Parent RDD: numbersRDD
//Derived RDD: evenNumbersRDD
//Transformation: filter for even number， return rdd: [2, 4]
println("Even Numbers (filter): " + evenNumbersRDD.collect().mkString(", "))
val wordsRDD = sc.parallelize(Seq("hello world", "spark scala"))
val individualWordsRDD = wordsRDD.flatMap(sentence => sentence.split(" "))
//Parent RDD: wordsRDD
//Derived RDD: individualWordsRDD
//Transformation: flatMap, flatten ans split with space, return rdd: ["hello", "world", "spark", "scala"]
println("Individual Words (flatMap): " + individualWordsRDD.collect().mkString(", "))
val duplicateNumbersRDD = sc.parallelize(Seq(1, 2, 2, 3, 4, 4, 5))
val distinctNumbersRDD = duplicateNumbersRDD.distinct()
//Parent RDD: duplicateNumbersRDD
//Derived RDD: distinctNumbersRDD
//Transformation: distinct, remove duplicates， return rdd: [1, 2, 3, 4, 5]
println("Distinct Numbers (distinct): " + distinctNumbersRDD.collect().mkString(", "))

val moreNumbersRDD = sc.parallelize(Seq(6, 7, 8))
val combinedNumbersRDD = numbersRDD.union(moreNumbersRDD)
//Parent RDDs: numbersRDD, moreNumbersRDD
//Derived RDD: combinedNumbersRDD
//Transformation: union , combine two rdds, return rdd: [1, 2, 3, 4, 5, 6, 7, 8]
val wordCountRDD = individualWordsRDD.map(word => (word, 1)) 
//Parent RDD: individualWordsRDD
//Derived RDD: wordCountRDD
//Transformation: map with key-value pairs, return rdd: [("hello", 1), ("world", 1), ...]
val totalWordCountsRDD = wordCountRDD.reduceByKey(_ + _)
//Parent RDD: wordCountRDD
//Derived RDD: totalWordCountsRDD
//Transformation: reduceByKey , count by keys
val sortedWordCountsRDD = totalWordCountsRDD.sortByKey()
//Parent RDD: totalWordCountsRDD
//Derived RDD: sortedWordCountsRDD
//Transformation: sortByKey , sort by keys in alphabetical order