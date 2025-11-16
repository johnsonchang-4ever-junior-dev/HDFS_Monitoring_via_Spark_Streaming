package streaming

import org.apache.spark.SparkConf
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.streaming.{Seconds, StreamingContext}

object a3 { //Assignment_3

  // Define update function for running total
  def updateFunction(newValues: Seq[Int], runningCount: Option[Int]): Option[Int] = {
    // Add all new values from this batch to the previous total
    val newCount = runningCount.getOrElse(0) + newValues.sum
    // *** getOrElse(0) *** not taught
    // Option[...] because maybe this is the first time the word appears, so there might not be an old count yet. None or Some(2)
    Some(newCount)
  }

  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      System.err.println("Usage: a3 <input_directory> <output_directory>")
      System.exit(1)
    }
    // Create the context with a 3 second batch size
    val sparkConf = new SparkConf().setAppName("a3").setMaster("local[*]");
    val ssc = new StreamingContext(sparkConf, Seconds(3))
    val nonAlphaChars = Set('0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '!', '@', '#', '$', '%', '^', '&', '*', '(', ')', '-', '_', '=', '+', '[', ']', '{', '}', '|', '\\', ';', ':', '\'', '"', ',', '.', '<', '>', '/', '?')
    // use set() is faster
    val sc = ssc.sparkContext  // Get SparkContext
    val broadcastNonAlpha = sc.broadcast(nonAlphaChars)
    ssc.checkpoint("/s12345/checkpoint")

    // Create the FileInputDStream on the directory and use the
    // stream to count words in new files created


    //Task 1
    val lines = ssc.textFileStream(args(0))
    val words = lines.flatMap(line => line.toLowerCase.split(" ")
      .filter(word => word.length >= 3))
      .filter(word => !word.exists(c => broadcastNonAlpha.value.contains(c)))

    val wordCounts = words.map(x => (x, 1)).reduceByKey(_ + _)

//    wordCounts.print()
    //Remove all .print() calls.


    var task1Counter = 0
    var task1suffix = ""
    wordCounts.foreachRDD { rdd =>
      //count()-returns the number of elements in RDD
      task1Counter += 1
      task1suffix = "0" * (3 - task1Counter.toString.length) + task1Counter.toString
      rdd.saveAsTextFile(args(1) + "/task1-" + task1suffix)
    }

    // Task 2 - Co-occurrence frequency
    val pairs = lines.flatMap { line =>
      val cleanWords = line.toLowerCase.split(" ")
        .filter(w => w.length >= 3)
        .filter(w => !w.exists(c => broadcastNonAlpha.value.contains(c)))
      for {
        i <- 0 to (cleanWords.length - 1 )
        j <- 0 to (cleanWords.length - 1 )
        if i != j
      } yield ((cleanWords(i), cleanWords(j)), 1)
    }
    val coOccurCounts = pairs.reduceByKey(_ + _)

//    coOccurCounts.print()
    // Remove all .print() calls.

    var task2Counter = 0
    var task2suffix = ""
    coOccurCounts.foreachRDD { rdd =>
      task2Counter += 1
      task2suffix = "0" * (3 - task2Counter.toString.length) + task2Counter.toString
      rdd.saveAsTextFile(args(1) + "/task2-" + task2suffix)
    }


    val runningCounts = coOccurCounts.updateStateByKey(updateFunction _)

//    runningCounts.print()
    //Remove all .print() calls.

    var task3Counter = 0
    var task3suffix = ""
    runningCounts.foreachRDD { rdd =>
      task3Counter += 1
      task3suffix = "0" * (3 - task3Counter.toString.length) + task3Counter.toString
      rdd.saveAsTextFile(args(1) + "/task3-" + task3suffix)
    }

    ssc.start()
    ssc.awaitTermination()
  }
}




//spark-submit --class streaming.a3 --master yarn --deploy-mode client a3.jar hdfs:///input hdfs:///output














