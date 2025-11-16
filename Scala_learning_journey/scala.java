
<---Types of RDD Operations,Transformations--->

Both map()and flatMap()apply a function to every element in your RDD,

map()—One In,One Out Keeps list shape

val data=["apple banana","cat dog"]val result=data.map(x=>x.toUpperCase)
// result = ["APPLE BANANA", "CAT DOG"]

flatMap()—One In,Many Out Flattens nested lists

val result_2=data.flatMap(line=>line.split(" "))
// result_2 = ["apple", "banana", "cat", "dog"]

filter()count()

val mapFile=data.flatMap(lines=>lines.split(" ")).filter(value=>value=="spark")println(mapFile.count())

union(dataset)intersection(other-dataset)#fine duplicates distinct()#Remove duplicate data.

RDD1 are(Spark,Spark,Hadoop,Flink)RDD2 are(Big data,Spark,Flink)

rdd.union(rdd2)will give elements(Spark,Spark,Spark,Hadoop,Flink,Flink,Big data).rdd.intersection(rdd2)will give elements(Spark,Flink).rdd.distinct()will give elements(Spark,Hadoop,Flink).

groupByKey()mapValues()sortByKey()

When you have an RDD made of key–value pairs,mapValues()lets you change only the values and the value only.(do something like count,sum,or multiply)

val rdd1=sc.parallelize(Seq(('a',1),('b',1),('a',1)))
// Step 1: Group by key
val grouped=rdd1.groupByKey()
// grouped = [("a", [1, 1]), ("b", [1])]

// Step 2: Use mapValues() to count how many items each key has
val counted=grouped.mapValues(x=>x.size)
// counted = [("a", 2), ("b", 1)]

// Step 3: Sort and collect
val result=counted.sortByKey().collect()
// result = [("a", 2), ("b", 1)]

reduceByKey()val words=Array("one","two","two","four","five","six","six","eight","nine","ten")

val data=spark.sparkContext.parallelize(words) // Step 1: Create an RDD from the array
.map(w=>(w,1)) // Step 2: Turn each word into a pair (word, 1)
.reduceByKey(_+_) // Step 3: Add up counts for each word

//or just val rdd2 = rdd1.map((_, 1)).reduceByKey(_ + _)

data.foreach(println)("one",1)("two",2)("four",1)("five",1)("six",2)("eight",1)("nine",1)("ten",1)

<---Types of RDD Operations Actions--->The values returned by action are stored to the driver or external storage.

#Create an RDD by loading a file from storage system val data=spark.read.textFile("spark_test.txt").rdd#Not executed yet!val mapFile=data.flatMap(lines=>lines.split(" ")).filter(value=>value=="spark")#Not executed yet!println(mapFile.count())#Action triggers

count()-returns the number of elements in RDD.collect()-returns entire RDDs content to driver program.

val data=spark.sparkContext.parallelize(Array(("A",1),("B",2),("C",3)))val collected=data.collect()println(collected.mkString(", "))

// capped output(put a maximum limit)
take(n)-returns the first n

elements.takeSample(withReplacement,n,[seed])-Takes a random sample of elements,-withReplacement:true or false—whether you allow the same item to appear twice.-num:how many items to take.-seed:random number seed(optional,for reproducible results).

val data=spark.sparkContext.parallelize(Array(('k',5),('s',3),('s',4),('p',7),('t',8),('k',6)),3)val group=data.groupByKey().collect()#(s,[3,4]),(p,[7]),(t,[8]),(k,[5.6])val twoRec=group.take(2)twoRec.foreach(println)#(s,[3,4])#(p,[7])

CountByKey()-returns the count of elements for each key in the RDD.saveAsTextFile(path)-saves the RDD as a text file(or set of text files)in a given path.

foreachRDD()

SparkContext connects your Driver to the cluster.It tells Spark how to distribute the work.It sends your job to the DAG Scheduler to plan it out.Then it splits this graph into stages based on shuffle boundaries(like reduceByKey or join).No shuffle needed within one stage.

r11 is a new RDD created by applying a map on r00 Spark records:r11 came from r00 using map()This chain of parent–child connections is called RDD Lineage.RDD Lineage=“Transformation History”

RDD Lineage="memory of the past"DAG="plan for the future"

val sparkConf = new SparkConf().setAppName("MyApp").setMaster("local[*]")
val sc=new SparkContext(sparkConf)
val rdd=sc.textFile("data.txt")

What is SparkSession?It’s a new unified entry point that combines everything—RDD,DataFrame,and Dataset APIs.

You can still access the underlying SparkContext through it.

spark.range(5).show() // uses SparkSession
sc.parallelize(1 to 5) // uses SparkContext

// Create SparkContext
val sparkConf = new SparkConf().setAppName("MyApp").setMaster("local[*]")
val sc=new SparkContext(sparkConf)
// Read a text file into an RDD
val rdd=sc.textFile("data.txt")
// Count how many lines are in the file
val lineCount=rdd.count()println(s"Total lines: $lineCount")

// Create SparkSession(API)
val spark=SparkSession.builder().appName("Example").getOrCreate()
// Read a text file as a DataFrame (modern API)
val df=spark.read.text("data.txt")
// Count how many lines are in the file
val lineCount=df.count()println(s"Total lines: $lineCount")

//scala
def functionName(parameterList):ReturnType={
// function body
return expression}

def→used to define a function functionName→the name of your function parameterList→inputs(like variables inside parentheses)ReturnType→the type of value the function gives back return→sends back the result

object Add{def addInt(a:Int,b:Int):Int={var sum:Int=0 sum=a+b return sum}}



Unit Return Type(No Return Value)object Hello{def printMe():Unit={println("Hello, Scala!")}}

🧠If the function is inside an object,you can call it using the object name.Demo.addInt(5,7)or just addInt(5,7)if inside the same object.

// Example(Demo):
object Demo { 
  def main(args: Array[String]) { 
        println( "Returned Value : " + addInt(5,7) ); 
  } 

  def addInt( a:Int, b:Int ) : Int = {
        var sum:Int = 0 
        sum = a + b 
        return sum 
  } 
} 
// Returned Value:12

Anonymous Function(Lambda)Anonymous functions are functions without a name.

object AnonymousDemo{def main(args:Array[String]):Unit={

// Normal anonymous function
var function1=(x:Int,y:Int)=>x+y

// Short form anonymous function uses '_' placeholders
var function2=(_:Int)+(_:Int)

println(function1(5,5)) // Output: 10
println(function2(7,3)) // Output: 10
}}

// Example Demo1
object Demo1 { 
     def main(args: Array[String]) { 
        println( "multiplier(1) value = " + multiplier(1) ) 
        println( "multiplier(2) value = " + multiplier(2) ) 
      } 

      var factor = 3 
      val multiplier = (i:Int) => i * factor 
} 
println("multiplier(1) value = "+multiplier(1))
println("multiplier(2) value = "+multiplier(2))}}
// multiplier(1)value=3 
// multiplier(2)value=6
Here factor is defined outside the function.i→local parameter factor→external variable multiplier is now a closure,because it closes over factor.

A trait in Scala is like a mini-

class that
holds reusable
methods and

fields (variables).
You can think of it as a “code template” that can be mixed into any class.




obj.isInstanceOf[B]	Returns true/false — checks if obj is of type B.
obj.asInstanceOf[B]	Converts (casts) the object obj to

type B (if possible).

val a: Any = "Hello"
a.isInstanceOf[String]   // true
a.asInstanceOf[String]   // returns "Hello" as String


A trait in Scala is like a template of reusable features — it can contain:

abstract fields (no value yet),

abstract methods (no body yet),
and even fully implemented methods.

// Example Demo2 == Demo9
trait Equal {
   def isEqual(x: Any): Boolean
   def isNotEqual(x: Any): Boolean = !isEqual(x)
}

class Point(xc: Int, yc: Int) extends Equal {
   var x: Int = xc
   var y: Int = yc
   
   def isEqual(obj: Any) = obj.isInstanceOf[Point] && obj.asInstanceOf[Point].x == y
}

object Demo2 {
   def main(args: Array[String]) {
      val p1 = new Point(2, 3)
      val p2 = new Point(2, 4)
      val p3 = new Point(3, 3)

      println(p1.isNotEqual(p2))
      println(p1.isNotEqual(p3))
      println(p1.isNotEqual(2))
   }
}


// Example Demo4
trait Pet {
  val name: String  // abstract field — must be implemented later
}
class Cat(val name: String) extends Pet
class Dog(val name: String) extends Pet
// extends Pet, Makes Cat and Dog part of the Pet “family”.
// Both Cat and Dog implement the abstract field name.
object Demo4 {
  def main(args: Array[String]){
     val dog = new Dog("Harry") 
     val cat = new Cat("Sally") 
     val animals = ArrayBuffer.empty[Pet] 

     animals.append(dog)    
     animals.append(cat) 
  
     animals.foreach(pet => println(pet.name))
  }
}
// Output:
// Harry
// Sally


// Example Demo5
trait Iterator[A] {
  def hasNext: Boolean
  def next(): A
}
// // This defines a generic template for any iterator — something that can “go to the next item” and “check if more exist”.

class IntIterator(to: Int) extends Iterator[Int] {
  private var current = 0
  // val = constant (cannot change)
  // var = variable (can change)
  // Create a box named current, put number 0 inside, and allow it to change later.”
  // private — means only this class can see it
  override def hasNext: Boolean = current < to
  // To override something means to replace or update an existing thing with a new version.
  override def next(): Int = {
    if (hasNext) {
      val t = current      // store the current number
      current += 1         // move to the next number
      t                    // return the stored one
    } else 0               // if there’s no next, just return 0
  }
}

object Demo5 {
  def main(args: Array[String]) {
    val iterator = new IntIterator(10)
    println(iterator.next())  // returns 0
    println(iterator.next())  // returns 1
  }
}
// 1️⃣ iterator starts with current = 0
// 2️⃣ First next():
// checks hasNext → true
// prints 0, sets current = 1
// 3️⃣ Second next():
// checks hasNext → true
// prints 1, sets current = 2



import java.io._
// Example Demo3
// Brings in Java’s Input/Output library (Scala can use Java’s file tools).
object Demo3 {
  def main(args: Array[String]) {
    val writer = new PrintWriter(new File("test.txt"))
    // new File("test.txt") → Creates a File object representing a text file named test.txt.
    writer.write("Hello Scala")
    writer.close()
  }
}


// Example Demo6 + Demo7
import scala.io.Source

object Demo6_7
{

  def main(args:Array[String]) {
    print("Please enter your input : \n")
    val line=scala.io.StdIn.readLine()
    println("Thanks, you just typed: " + line) 
    println("Following is the content read:\n")
    Source.fromFile(line).foreach(c => print(c.toUpper))}// or just (print), or (println). 
    // Think of Source as a book reader from the Scala library scala.io.Source.
    // fromFile(line): “Open the file whose name (or path) is written in the variable line.”
  }
  // scala.io.StdIn.readLine() → Waits for the user to type something (like a file
  // name).
  // Example: You type test.txt
  // So it prints: Hello Scala

// Basic class
// Demo8
class Point(val xc: Int, val yc: Int) {
   var x: Int = xc
   var y: Int = yc
   
   def move(dx: Int, dy: Int) {
      x = x + dx
      y = y + dy
      println ("Point x location : " + x);
      println ("Point y location : " + y);
   }
}

val pt = new Point(10, 20)
pt.move(10, 10)

// Location is the subclass of point
// a class can extend only one superclass but any number of traits

class Location(override val xc: Int, override val yc: Int, val zc: Int) extends Point(xc, yc) {
    // Because Point already defines xc and yc, you must say override when redefining them in the subclass.
    // Location automatically gets all the non-private variables and methods from Point.
    // So x and y are already available (inherited from Point).
    // You can directly reuse them without re-declaring.
    var z: Int = zc
    def move(dx: Int, dy: Int, dz: Int) {
        x = x + dx
        y = y + dy
        z = z + dz
        println("Point x location : " + x)
        println("Point y location : " + y)
        println("Point z location : " + z)
    }
}

object Demo8 {
   def main(args: Array[String]) {
      val loc = new Location(10, 20, 15);

      // Move to a new location
      loc.move(10, 10, 5);
   }
}

// private → only inside Animal
// protected methods accessible in subclass(Dog extends Animal)
class Animal {
  private def sleep() = println("sleeping")

  protected def eat() = println("eating")

    def walk()=println("walking")
  }

  class Dog extends Animal {
      def demo()= {
        // sleep() // ❌ Error: private method, not accessible
        eat() // ✅ OK: protected methods accessible in subclass
        walk() // ✅ OK: public methods accessible everywhere
        }
    }

    object Demo
    {

      def main(args:Array[String])= {
        val dog=new Dog()
        // dog.sleep() // ❌ private → only inside Animal
        // dog.eat() // ❌ protected → only inside Dog or subclasses
        dog.walk() // ✅ public → accessible anywhere
        }
      }

      // s interpreter
      val name = "James"

println(s"Hello, $name")        // → Hello, James
println(s"1 + 1 = ${1 + 1}")    // → 1 + 1 = 2
// $name inserts a variable.
// ${expression} evaluates an expression and inserts the result.

// f interpreter
val height = 1.9d
println(f"$name%s is $height%2.2f meters tall") // → James is 1.90 meters tall
// %s means string
// %s → string format
// %f → floating-point number
// %2.2f → format number with 2 digits after decimal point


Wider transformations v.s Narrow transformations

Narrow transformations(no data movement)—like map(), filter(), flatmap(), union() —can be done on each partition without needing data from other partitions.
Wider

transformations(called shuffle transformations)—like groupByKey()

and reduceByKey()—require data from multiple partitions and may involve shuffling data across the network. they shuffle the data between partitions.



val filtered = wordCounts.filter(_._2 >= threshold)
    // we want the second field to be >= than threshold
    //it can also be written by 
    // wordCounts .filter(x => x._2 >= threshold)

// <--------------------------------W10 in-class spark-shell exercises-------------------------------->

val pigs = sc.textFile("hdfs:///user/hadoop/3littlepigs")

pigs.map(x => x.split(" ").length).collect()
// Array(4, 4)
// Explanation:
// Line 1: "Once upon a time" → 4 words
// Line 2: "there were three pigs" → 4 words

pigs.map(x => x.length).collect()
// Array(16, 22)
// Explanation:
// Line 1: "Once upon a time" → 16 characters
// Line 2: "there were three pigs" → 22 characters


pigs.map(x => x.split(" ").size).collect()
// Array(4, 4)
// Explanation:
// Line 1: "Once upon a time" → 4 words
// Line 2: "there were three pigs" → 4 words

pigs.map(x => x.length).collect()
// Array(16, 22)
// Explanation:
// Line 1: "Once upon a time" → 16 characters
// Line 2: "there were three pigs" → 22 characters

pigs.map(x => x.split(" ").size).collect()
// Array(4, 4)
// Explanation:
// Line 1: "Once upon a time" → 4 words
// Line 2: "there were three pigs" → 4 words


pigs.map(x => x.toCharArray).collect()
// Array(
//   Array('O', 'n', 'c', 'e', ' ', 'u', 'p', 'o', 'n', ' ', 'a', ' ', 't', 'i', 'm', 'e'),
//   Array('t', 'h', 'e', 'r', 'e', ' ', 'w', 'e', 'r', 'e', ' ', 't', 'h', 'r', 'e', 'e', ' ', 'p', 'i', 'gs')
// )
pigs.map(x => x.toCharArray.size).collect()
// Array(16, 22)
// Explanation:
// Line 1: "Once upon a time" → 16 characters
// Line 2: "there were three pigs" → 22 characters


scala> val rdd = sc.parallelize(Seq("Where is the 3 pigs", "fairy land "))
// Seq is a Scala sequence — basically a small collection of strings.
// In this case, it has two elements
// So this is a local Scala object — it exists only in the driver program’s memory.
// The parallelize() method converts a local Scala collection into a distributed RDD (Resilient Distributed Dataset).
// Spark breaks the data into partitions, which can be processed in parallel across multiple nodes (or CPU cores).

scala> rdd.collect
// Array("Where is the 3 pigs", "fairy land ")
scala> rdd.map(x => x.split(" ")).collect
// Array[Array(String)] = Array(Array("Where", "is", "the", "3", "pigs"), Array("fairy", "land"))
scala> rdd.map(x => x.split(" ")).count
// Long = 2
scala> rdd.flatMap(x => x.split(" ")).collect
// Array[String] = Array("Where", "is", "the", "3", "pigs", "fairy", "land")
scala> rdd.flatMap(x => x.split(" ")).count
// Long = 7

scala> rdd.filter( lines=> lines.contains("pigs")).collect
// Array[String] = Array("Where is the 3 pigs")


scala> rdd.filter( lines => lines.toLowerCase.contains("G")).collect
// Array[String] = Array()
// use .toUpperCase() or .toLowerCase() to ignore case


// mapPartitions is similar to map, but instead of processing each element one by one, it processes a whole partition (block) of elements at once.

// | Feature     | `map()`                      | `mapPartitions()`                               |
// | ----------- | ---------------------------- | ----------------------------------------------- |
// | Called      | Once **per element**         | Once **per partition**                          |
// | Input       | Single element               | Iterator of all elements in a partition         |
// | Function    | `T => U`                     | `Iterator[T] => Iterator[U]`                    |
// | Performance | Slower (more function calls) | Faster (fewer function calls)                   |
// | Memory      | Lightweight                  | May use more memory (keeps partition in memory) |


val rdd = sc.parallelize(1 to 10, 3) // So we have 3 partitions:
// Partition 0 → [1, 2, 3, 4]
// Partition 1 → [5, 6, 7]
// Partition 2 → [8, 9, 10]
val result = rdd.map(x => x * 2)
// Spark calls your function 10 times (once for each element).
// def mapPartitions[U: ClassTag](f: Iterator[T] => Iterator[U]): RDD[U]
val result = rdd.mapPartitions(iter => iter.map(_ * 2))
// Spark calls your function 3 times (once for each partition).
// it calls your function once per partition, giving x an Iterator[Int] over the partition’s numbers.

// Another example:
val rdd = sc.parallelize(1 to 10, 2)
val result_rdd = rdd.mapPartitions(iter => {
  val list = iter.toList // .toList converts that iterator into a normal Scala List (so you can sum it).
  val sum = list.sum
  List(sum).iterator
})
result_rdd.collect()


// mapPartitions() runs once per partition, not once per element.
scala> sc.parallelize(1 to 9, 3).map(lines=>(lines, "Hello")).collect
// Array[(Int, String)] = Array((1, "Hello"), (2, "Hello"), (3, "Hello"), (4, "Hello"), (5, "Hello"), (6, "Hello"), (7, "Hello"), (8, "Hello"), (9, "Hello"))
sc.parallelize(1 to 9, 3).mapPartitions(partition_iter => partition_iter.map(_ => "Hello")).collect
// Array[String] = Array("Hello", "Hello", ..., "Hello")  // 9 times Because partition_iter.map(_ => "Hello") runs for every element, not once per partition.
scala> sc.parallelize(1 to 9, 3).mapPartitions(partition_iter => (Array("Hello".iterator))).collect
// Array[String] = Array("Hello", "Hello", "Hello")
// Explanation:
// Partition 0 → [1, 2, 3] → "Hello"
// Partition 1 → [4, 5, 6] → "Hello"
// Partition 2 → [7, 8, 9] → "Hello"
// .iterator converts string "Hello" into iterator because mapPartitions() takes iterator.
// Array("Hello").iterator is Iterator[String]
// Array("Hello".iterator) is Array[Iterator[Char]] because "Hello".iterator is turned into Iterator[Char] first.
// simply returns a new iterator that contains "Hello". Spark runs this function 3 times
// // def mapPartitions[U: ClassTag](f: Iterator[T] => Iterator[U]): RDD[U]
// All elements in a partition(Iterator[T]) is replaced by a new Iterator[U](Iterator("Hello"))


scala> sc.parallelize(1 to 9, 3).mapPartitions(x=>(List(x.next,x.hasNext).iterator)).collect
// Why List(x.next) ?
//x.next gives you a single Int (like 1)
//convert it back into an iterator, we wrap it in a small collection and then call .iterator:
// | Partition | Iterator Elements | `x.next` | Returned Iterator |
// | --------- | ----------------- | -------- | ----------------- |
// | 1         | [1, 2, 3]         | 1(Int)   | Iterator(1)       |
// | 2         | [4, 5, 6]         | 4(Int)   | Iterator(4)       |
// | 3         | [7, 8, 9]         | 7(Int)   | Iterator(7)       |
// | Partition | Elements  | `x.next`     | `x.next.next` | Returned    |
// | --------- | --------- | ------------ | ------------- | ----------- |
// | 1         | [1, 2, 3] | consumes 1,2 | returns 2     | Iterator(2) |
// | 2         | [4, 5, 6] | consumes 4,5 | returns 5     | Iterator(5) |
// | 3         | [7, 8, 9] | consumes 7,8 | returns 8     | Iterator(8) |
// | Expression                        | Consumed elements | Returned    | Output      |
// | --------------------------------- | ----------------- | ----------- | ----------- |
// | `List(x.next).iterator`           | 1                 | 1st element | `[1, 4, 7]` |
// | `List(x.next.next).iterator`      | 2                 | 2nd element | `[2, 5, 8]` |
// | `List(x.next.next.next).iterator` | 3                 | 3rd element | `[3, 6, 9]` |
// List(…) for lists
// Array(…) for arrays
// Seq(…) for general sequences
// parallelize(Array(…)) to create an RDD from an array
// parallelize(Seq(…)) to create an RDD from a sequence
// parallelize(List(…)) to create an RDD from a 'list' 
// parallelize(-2 to 2) to create an RDD from a 'range' Range(-2, 3)
scala> sc.parallelize(1 to 9, 3).mapPartitions(x=>(List(x.next,x.next,"|").iterator)).collect
// Array[Any] = Array(1, 2, "|", 4, 5, "|", 7, 8, "|")
scala> sc.parallelize(1 to 9, 3).mapPartitions(x=>(List(x.next, x.next, x.next, x.hasNext).iterator)).collecte
// Array[Any] = Array(1, 2, 3, false, 4, 5, 6, false, 7, 8, 9, false)


// Create an RDD with 4 partitions
val data = spark.sparkContext.parallelize(1 to 16, 4)
// Apply mapPartitions to the RDD
val result = data.mapPartitions { partitionIterator =>
  // This code runs once per partition
  println("Processing a partition...")
  // This code runs for each element within the partition
  val processedElements = partitionIterator.map { element =>
    element * 2 // Double each element
  }
  // Return an iterator of the processed elements
  processedElements  // ✅ return Iterator[Int]
  // or processedElements.toList.iterator // ✅ return Iterator[Int]
  // or processedElements.toArray.iterator // ✅ return Iterator[Int]
  // List(processedElements).iterator Iterator[Iterator[Int]] iterator of iterators ❌
}

// Collect and print the result
result.collect().foreach(println)


scala> val mp = sc.parallelize(List("One","Two","Three","Four","Five","Six","Seven","Eight","Nine"), 3)
scala> mp.mapPartitionsWithIndex((index, iterator) => {iterator.toList.map(x => x + "->" + index ).iterator} ).collect
// Array[String] = Array("One->0", "Two->0", "Three->0", "Four->1", "Five->1", "Six->1", "Seven->2", "Eight->2", "Nine->2")
// | Feature           | sample()                               | takeSample()                            |
// | ----------------- | -------------------------------------- | --------------------------------------- |
// | Type              | **Transformation**                     | **Action**                              |
// | Returns           | RDD, not a final array                 | Scala array (Array[Int])                |
// | When executed     | Lazily (only when an action follows)   | Immediately (triggers a Spark job)      |
// | Used for          | Creating a smaller RDD sample          | Fetching a random elements directly     |
// | Typical output    | RDD[T]                                 | Array[T]                                |
// | Replacement option| sample(withReplacement, fraction, seed)| takeSample(withReplacement, count, seed)|
// | Fraction or Count | Takes a fraction of the dataset        | Takes an exact number of elements       |



//rdd.sample(withReplacement, fraction, seed)
// withReplacement = true, the same element might appear multiple times
// fraction: fraction = 0.4, each element has a 40% chance to appear.
// seed: random number seed (optional, for reproducible results).
scala> sc.parallelize(1 to 10).sample(true, .4).collect
// Array[String] = Array(1, 1, 5, 6, 8)
// Expected count = 10 * 0.4 = 4 elements, but that’s an average, not a guarantee.
scala> sc.parallelize(1 to 20, 4).takeSample(false,4)
// Array[Int] = Array(11, 12, 1, 19)
scala> sc.parallelize(1 to 20, 4).takeSample(true,4)
// Array[Int] = Array(13, 20, 13, 5) // some numbers may appear multiple times
scala> sc.parallelize(1 to 20, 4).takeOrdered(7)
// Array[Int] = Array(1, 2, 3, 4, 5, 6, 7)
scala> sc.parallelize(1 to 20, 4).top(7)
// Array[Int] = Array(20, 19, 18, 17, 16, 15, 14)
scala> sc.parallelize(1 to 20, 4).take(5)
// Array[Int] = Array(1, 2, 3, 4, 5)




scala> val rdd1 = sc.parallelize(List("apple","orange","orange"))
scala> val rdd2 = sc.parallelize(List("red","green"))

rdd1.cartesian(rdd2).collect // pair each element in rdd1 with each element in rdd2
// Array[(String, String)] = Array(("apple", "red"), ("apple", "green"), ("orange", "red"), ("orange", "green"), ("orange", "red"), ("orange", "green"))
rdd1.union(rdd2).collect
// Array[String] = Array("apple", "orange", "orange", "red", "green")
rdd1.intersection(rdd2).collect
// Array[String] = Array() // no common elements
rdd1.distinct.collect
// Array[String] = Array("apple", "orange") // removes duplicates

scala> val rdd1 = sc.parallelize(-2 to 2) // Range(-2, 3)
scala> val rdd2 = sc.parallelize(1 to 5)
scala> rdd1.intersection(rdd2).collect
// Array[Int] = Array(1, 2)
scala> rdd1.subtract(rdd2).collect
// Array[Int] = Array(-2, -1, 0)



scala> val rdd = sc.parallelize(List("Hello Hello Spark Apache Hello Dataneb Dataneb Dataneb Spark"))
scala> val kv = rdd.flatMap(x => x.split(" ")).map(x => (x, 1))
scala> kv.groupByKey().collect
// Array[(String, Iterable[Int])] = Array(("Hello", CompactBuffer(1, 1, 1)), ("Spark", CompactBuffer(1, 1)), ("Apache", CompactBuffer(1)), ("Dataneb", CompactBuffer(1, 1, 1)))
scala> kv.reduceByKey((x, y) => x + y).collect // or .reduceByKey(_ + _)
// Array[(String, Int)] = Array(("Hello", 3), ("Spark", 2), ("Apache", 1), ("Dataneb", 3))

//aggregateByKey
rdd.aggregateByKey(zeroValue)(seqOp, combOp)
// | Parameter   | Meaning                                          |
// | ----------- | ------------------------------------------------ |
// | `zeroValue` | Initial “starting value” for aggregation         |
// | `seqOp`     | combine within each partition (local aggregation)|
// | `combOp`    | combine between partitions (final aggregation)   |
scala> kv.aggregateByKey(0)((x, y)=> x+y, (k, v)=> k+v ).collect
// Array[(String, Int)] = Array(("Hello", 3), ("Spark", 2), ("Apache", 1), ("Dataneb", 3))

scala> kv.aggregateByKey(2)((x, y)=> x+y, (k, v)=> k+v ).collect
// Array[(String, Int)] = Array(("Hello", 5), ("Spark", 4), ("Apache", 3), ("Dataneb", 5))
// aggregateByKey(2) means the final counts are all increased by 2

// rdd.sortByKey(ascending = true, numPartitions (optional) )
scala> kv.sortByKey(true).collect
// Array[(String, Int)] = Array(("Apache", 1), ("Dataneb", 1), ("Dataneb", 1), ("Dataneb", 1), ("Hello", 1), ("Hello", 1), ("Hello", 1), ("Spark", 1), ("Spark", 1))
scala> kv.sortByKey(false).collect
// Array[(String, Int)] = Array(("Spark", 1), ("Spark", 1), ("Hello", 1), ("Hello", 1), ("Hello", 1), ("Dataneb", 1), ("Dataneb", 1), ("Dataneb", 1), ("Apache", 1))


//join()
scala> val rdd1 = sc.parallelize(List("Apple","Orange", "Banana", "Grapes", "Strawberry", "Papaya")).map(words => (words,1))
scala> val rdd2 = sc.parallelize(List("Apple", "Grapes", "Peach", "Fruits")).map(words => (words,1))
scala> rdd1.join(rdd2).collect
// Array[(String, (Int, Int))] = Array(("Apple", (1, 1)), ("Grapes", (1, 1)))

scala> rdd1.fullOuterJoin(rdd2).collect
// Array[(String, (Option[Int], Option[Int]))] = Array(("Apple", (Some(1), Some(1))), ("Grapes", (Some(1), Some(1))), ("Banana", (Some(1), None)), ("Orange", (Some(1), None)), ("Strawberry", (Some(1), None)), ("Papaya", (Some(1), None)), ("Peach", (None, Some(1))), ("Fruits", (None, Some(1))))

scala> rdd1.rightOuterJoin(rdd2).collect // there are also leftOuterJoin() and fullOuterJoin()
// Array[(String, (Option[Int], Int))] = Array(("Apple", (Some(1), 1)), ("Grapes", (Some(1), 1)), ("Peach", (None, 1)), ("Fruits", (None, 1)))



scala> val distData = sc.parallelize(1 to 16, 4)
// current partition size
scala> distData.partitions.size
// res0: Int = 4
scala> distData.mapPartitionsWithIndex((index, iter) => if (index == 0) iter else Iterator()).collect
// Array[Int] = Array(1, 2, 3, 4) 

scala> coalData = distData.coalesce(2)
// new partition size
scala> coalData.partitions.size
// res1: Int = 2
scala> coalData.mapPartitionsWithIndex((index, iter) => if (index == 0) iter else Iterator()).collect
// Array[Int] = Array(1, 2, 3, 4, 5, 6, 7, 8)


//repartition(numPartitions) 
// reshuffles the data to create exactly numPartitions partitions.
scala> val repartData = distData.repartition(2)
// new partition size
scala> repartData.partitions.size
// res2: Int = 2
scala> repartData.mapPartitionsWithIndex((index, iter) => if (index == 0) iter else Iterator()).collect
// Array[Int] = Array(1, 3, 6, 8, 9, 11, 13, 15)
scala> repartData.mapPartitionsWithIndex((index, iter) => if (index == 1) iter else Iterator()).collect
// Array[Int] = Array(2, 3, 4, 5, 7, 10, 12, 14, 16)


// yield 
val persons = List(
  ("Alice", 30, "Developer"),
  ("Bob", 25, "Designer"),
  ("Charlie", 35, "Developer"),
  ("Diana", 28, "Manager")
)
val seniorDevelopers = for {
  (name, age, occupation) <- persons   // generator: unpack tuple
  if occupation == "Developer"         // guard 1: must be Developer
  if age >= 30                         // guard 2: must be 30+
  fullName = s"$name Smith"            // definition: create new variable
} yield fullName                       // output result
// seniorDevelopers = List("Alice Smith", "Charlie Smith")


val numbers = List(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
val doubledEvenNumbers = for {
  n <- numbers          // generator: iterate through the list
  if n % 2 == 0         // guard: keep only even numbers
} yield n * 2           // yield: output new transformed values
// doubledEvenNumbers = List(4, 8, 12, 16, 20)


scala> val rdd = sc.parallelize(1 to 10).reduce(_+_) // or .reduce((x,y) => x+y)
scala> rdd
// rdd: Int = 55

val rdd_2 = sc.parallelize(Array("Hello", "Dataneb", "Spark")).reduce(_ + _)
scala> rdd_2
//rdd_2: String = HelloDatanebSpark

scala> val rdd = sc.parallelize(Array("Hello", "Dataneb", "Spark")).map(x => (x, x.length)).collect
// rdd: Array[(String, Int)] = Array(("Hello", 5), ("Dataneb", 7), ("Spark", 5))

scala> val rdd = sc.parallelize(Array("Hello", "Dataneb", "Spark")).map(x => (x, x.length)).flatMap(x => List(x._2)).collect
//or
scala> val rdd = sc.parallelize(Array("Hello", "Dataneb", "Spark")).map(x => (x.length)).collect
// rdd: Array[Int] = Array(5, 7, 5)

scala> sc.parallelize(1 to 12, 4).collect
// Array[Int] = Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
scala> sc.parallelize(1 to 12, 4).count
// Long = 12
scala> sc.parallelize(1 to 12, 4).take(5)
// Array[Int] = Array(1, 2, 3, 4, 5)
scala> sc.parallelize(1 to 12, 4).first
// Int = 1


scala> sc.parallelize(Array("Apple","Banana","Grapes","Grapes","Banana")).map(k=>(k,1)).countByKey()
// Map[String, Long] = Map("Apple" -> 1, "Banana" -> 2, "Grapes" -> 2 )

scala> sc.parallelize(Array("Apple","Banana","Grapes","Grapes","Banana")).saveAsTextFile("hdfs:///user/hadoop/sampleFruits.txt")
//Go to check the number of partitions of the output file using
// “hadoop fs -ls /user/hadoop/sampleFruits.txt/”

//You can reduce the number of files by coalesce transformation.
scala> sc.parallelize(Array("Apple","Banana","Grapes","Grapes","Banana")).coalesce(1).saveAsTextFile("hdfs:///user/hadoop/sampleFruits.txt")


// saveAsObjectFile() is an action that tells Spark to serialize each RDD element as a Java object and save it to disk — usually in a directory on HDFS, S3, or local filesystem. like “Take my distributed dataset and store it permanently so I can read it back later.”
sc.parallelize(List(1, 2)).saveAsObjectFile("/Users/Rajput/sample")
// Inside it, Spark writes multiple part files (one per partition), like:
// part-00000
// part-00001
// _SUCCESS
// Each file contains the serialized binary form of your objects (not human-readable).
// How to read it back
val data = sc.objectFile[Int]("/Users/Rajput/sample")
data.collect()
// Array(1, 2)


scala> sc.parallelize("Hello").collect
// Array[Char] = Array('H', 'e', 'l', 'l', 'o')
scala> sc.parallelize(List("Hello")).collect
// Array[String] = Array("Hello")
scala> sc.parallelize("Hello").foreach(x=>println(x))
// H
// e
// l
// l
// o

//You can read in a file from HDFS (e.g., /3littlepigs.txt), count every word, and save the output to HDFS
scala> sc.textFile("/3littlepigs.txt").flatMap(_.split(" ")).map((_,1)).reduceByKey(_+_).saveAsTextFile("3littlepigs-wordcount")


// Every spark Actions
// | #  | Action                         | Description                                                       |
// | -- | ------------------------------ | ----------------------------------------------------------------- |
// | 1  | reduce(func)                   | Aggregates all elements in the RDD using the given function.      |
// | 2  | collect()                      | Returns all elements of the RDD as an array to the driver.        |
// | 3  | print()                        | Prints the first 10 elements of the RDD (for debugging).          |
// | 4  | count()                        | Returns the number of elements in the RDD.                        |
// | 5  | first()                        | Returns the first element in the RDD.                             |
// | 6  | take(n)                        | Returns the first n elements.                                     |
// | 7  | takeSample(boolean, num, seed?)| Returns a random sample of num elements; optional replacement.    |
// | 8  | takeOrdered(n)                 | Returns the smallest n elements in ascending order.               |
// | 9  | top(n)                         | Returns the largest n elements (opposite of takeOrdered).         |
// | 10 | countByKey()                   | Counts occurrences of each key in a (K, V) RDD.                   |
// | 11 | saveAsTextFile(path)           | Saves RDD elements as text files (in partitions).                 |
// | 12 | saveAsObjectFile(path)         | Saves RDD as serialized Java objects (binary).                    |
// | 13 | foreach(func)                  | Runs functions on each element in the RDD (executed on workers).  |
// | 14 | saveAsHadoopFiles()            | Saves RDD as Hadoop-compatible files.                             |
// | 15 | foreachPartition(func)         | Runs functions on each partition in the RDD (executed on workers).|
// | 16 | foreachRDD(func)               | Runs functions on each RDD in a DStream (for streaming data).     |


// | Example                                         |
// | sc.parallelize(1 to 15).reduce(_ + _)           |
// | sc.parallelize(1 to 20).collect()               |
// | sc.parallelize(1 to 20).count()                 |
// | sc.parallelize(1 to 20).first()                 |
// | sc.parallelize(1 to 20).take(5)                 |
// | sc.parallelize(1 to 20, 4).takeSample(false, 4) |
// | sc.parallelize(1 to 20).takeOrdered(5)
// | sc.parallelize(1 to 20).top(5)                  |
// | rdd.map(k => (k,1)).countByKey()                |
// | rdd.saveAsTextFile("sample.txt")                |
// | rdd.saveAsObjectFile("/Users/Rajput/sample")    |
// | rdd.foreach(x => println(x))                    |


// <--------------------------------W10 in-class spark-shell exercises-------------------------------->


// Shared Variables - Broadcast Variables and Accumulators
// | Don’t use shared variables when...                  | Reason                                      |
// | --------------------------------------------------- | ------------------------------------------- |
// | Can be done with normal transformations(map, reduce)| Transformations already operate efficiently.|
// | need read–write access on both driver and workers   | Read only and write only across workers     |
// | Storing per-key or per-record stateful streaming    | Use updateStateByKey or mapWithState instead|
// `updateStateByKey` or `mapWithState`: 
// Each worker has its own copy of the data.
// Workers can’t see each other’s updates
// There’s no guarantee of synchronization.
// Updates happen only within the worker, not globally per key.



// <-- Broadcast Variables(read only) -->
//Broadcast variables are read-only shared variables that Spark sends to all nodes (workers) in a cluster so that tasks can use them without repeatedly sending the same data over the network.
//They are a memory-efficient way to share small-to-medium pieces of data efficiently across all worker nodes.

// If you don’t use broadcast variables:
// Spark will send a copy of that data with every task.
// This means a lot of repeated network transfer → slower performance and high overhead.
// Instead:
// With broadcast variables, Spark sends the data once to each node (with many tasks).
// All tasks on that node can reuse the cached data locally.

//🧩 Example 1 — Transforming the data
val states = Map(("NY","New York"),("CA","California"),("FL","Florida"))
val countries = Map(("USA","United States of America"),("IN","India"))
val broadcastStates = spark.sparkContext.broadcast(states)
val broadcastCountries = spark.sparkContext.broadcast(countries) 
// You don't want that if you have 100 partitions, each worker gets its own duplicate copy.
// remember to add dependency (look up tutorial W10)
val data = Seq(
  ("James","Smith","USA","CA"),
  ("Michael","Rose","USA","NY"),
  ("Robert","Williams","USA","CA"),
  ("Maria","Jones","USA","FL")
)
val rdd = spark.sparkContext.parallelize(data)
// make data an RDD
val rdd2 = rdd.map(f => {
  //each f is a tuple like: ("James", "Smith", "USA", "CA")
  val country = f._3 // "USA"
  val state = f._4 // "CA"
  val fullCountry = broadcastCountries.value.get(country).get
  val fullState = broadcastStates.value.get(state).get
  // .value → gives access to the data stored inside the broadcast variable
  // .get(country) → looks up "USA" inside the broadcasted map (countries)
  // .get at the end → retrieves the actual value from the Option
  (f._1, f._2, fullCountry, fullState)
  // the outptut tuple is like: ("James", "Smith", "United States of America", "California")
})

System.out.println(rdd.collect().mkString("\n"))
System.out.println(rdd2.collect().mkString("\n"))

// output:
// (James,Smith,USA,CA)
// (Michael,Rose,USA,NY)
// (Robert,Williams,USA,CA)
// (Maria,Jones,USA,FL)

// (James,Smith,United States of America,California)
// (Michael,Rose,United States of America,New York)
// (Robert,Williams,United States of America,California)
// (Maria,Jones,United States of America,Florida)

//🧩 Example 2 — Filtering Stop Words
// input:
// Spark is great
// The weather is nice
// I love Spark and big data
val stopWords = Seq("the", "is", "and", "a", "in")
// ordered collection like List()checks each element one by one (slow).
// Set(..) is unordered which is the best for lookups(.contains) uses hash lookup (fast)
val broadcastStopWords = sc.broadcast(stopWords)
val lines = sc.textFile("data.txt")
val words = lines.flatMap(_.split(" "))
val filtered = words.filter(word => !broadcastStopWords.value.contains(word.toLowerCase)) 
// does the entier set {the, is, and, a, in} contain the word?
// if yes, remove it (filter it out) by returning false (!true = false)
// if no, keep it by returning true (!false = true)
filtered.collect().foreach(println)
// output:
// Spark
// great
// weather
// nice
// I
// love
// Spark
// big
// data

//🧩Example 3 — Lookup Table Join (Efficient Broadcast Join)
// input:
// 1,100
// 2,150
// 1,200
// 3,250

val productInfo = Map((1, "Apple"), (2, "Banana"), (3, "Orange"))
val productBroadcast = sc.broadcast(productInfo)
val sales = sc.textFile("sales.txt").map(_.split(",")).map(x => (x(0).toInt, x(1).toDouble))
val joined = sales.map { s => {
  val name = productBroadcast.value.getOrElse(s._1, "Unknown")
  (name, s._2)
}
}
joined.collect().foreach(println)

// output:
// (Apple,100.0)
// (Banana,150.0)
// (Apple,200.0)
// (Orange,250.0)



// <-- Accumulators(add only) -->
//Accumulator is a shared variable used for performing aggregations (like sums or counters) across tasks. (e.g., counting errors, events)
// Workers can add to the accumulator, but they can’t read its value (only the driver can read the final result)
// They’re most often used for:
// Counting occurrences (like lines, errors, etc.)
// Summing numeric values
// Debugging or monitoring Spark jobs

// 🧩 Example 1 — Counting Bad Lines
// input
// 100,200,300
// 200,400
// 300,500,600
// 200,100

val bl = sc.longAccumulator("Bad Lines")
val lines = sc.textFile("data.txt")
val parsed = lines.map(line => {
  if (line.split(",").length != 3) {
    bl.add(1)   // Add 1 if line is invalid
  }
  line
})
parsed.count()  // Action to trigger computation
println(s"Total bad lines: ${bl.value}")
// output:
// Total bad lines: 2

// 🧩 Example 2 — Measuring Total Processing Time
val timeAcc = sc.doubleAccumulator("Processing Time")

rdd.foreachPartition { partition =>
  val start = System.currentTimeMillis()
  partition.foreach(x => Thread.sleep(100)) // simulate work
  val end = System.currentTimeMillis()
  timeAcc.add(end - start)
}
println(s"Total processing time: ${timeAcc.value} ms")
// output:
// Total processing time: 403.0 ms







package org.example
import org.apache.spark.sql.SparkSession

object RDDAccumulator extends App {
  val spark = SparkSession.builder()
    .appName("Accumulator")
    .master("local")
    .getOrCreate()

// Example 1 — Counting lines longer than a threshold
val threshold = args(1).toInt
//args(0) → file path (e.g. hdfs:///RDDAccum.txt)
// args(1) → threshold value (e.g. 8)
var blankline = spark.sparkContext.longAccumulator("Blank Lines")
// Creates a long accumulator named "Blank Lines".
sc.textFile(args(0)).foreach { line =>
  if (line.length() > threshold) blankline.add(1)
  // Reads a text file from HDFS.
  // For every line: If the line is longer than the threshold, add 1 to the accumulator.
}

System.out.println(blankline)
// $ spark-submit --class org.example.RDDAccumulator --master yarn --deploy-mode client RDDAccumulator.jar hdfs:///RDDAccum.txt 8


val longAcc = spark.sparkContext.longAccumulator("SumAccumulator")
val rdd = spark.sparkContext.parallelize(Array(1,2,3,4,5,6,7,8,9,10))
rdd.foreach(x => longAcc.add(x))
// For each number x, calls: longAcc.add(x)
System.out.println(longAcc.value)
// $ spark-submit --class org.example.RDDAccumulator --master yarn --deploy-mode client RDDAccumulator.jar hdfs:///RDDAccum.txt 8

// expected output:
// The value returned by accumulator is 180
// ***********The value returned by accumulator is 55




def updateFunction(newValues: Seq[Int], runningCount: Option[Int]): Option[Int] = {
 val newCount = newValues.sum + runningCount.getOrElse(0)
 Some(newCount)
}
val lines = ssc.socketTextStream("localhost", 9999)
val words = lines.flatMap(_.split(" "))
val pairs = words.map(word => (word, 1))
//pairs :
// Batch_1("spark", 1), ("is", 1), ("great", 1), ("spark", 1)
// Batch_2("spark", 1), ("streaming", 1)
val runningCounts = pairs.updateStateByKey[Int](updateFunction _)
// updateStateByKey[Int]
// ("spark",newValues: [1,1]), ("is",newValues: [1]), ("great",newValues: [1]) // Batch_1
// ("spark",newValues: [1]), ("streaming",newValues: [1]) // Batch_2
//without the underscore, Scala might think you’re trying to call it right now.
//With _, you pass the function as an argument to Spark.
//[Int] tells Spark what type of state you are maintaining.
// updateFunction(Seq(1,1), None) → Some(2)     // spark in batch 1
//updateFunction(Seq(1), Some(2)) → Some(3)    // spark in batch 2
ssc.checkpoint(".")


// <----------Full example of Spark Streaming with updateStateByKey()---------->

// Notes for W11 a “live word counter” 🗣️ ➜ 📊 that remembers previous counts.


import org.apache.spark._
import org.apache.spark.streaming._

object StatefulNetworkWordCount {

  // Define update function for running total
  def updateFunction(newValues: Seq[Int], runningCount: Option[Int]): Option[Int] = {
    // Add all new values from this batch to the previous total
    val newCount = runningCount.getOrElse(0) + newValues.sum
    // *** getOrElse(0) *** not taught
    // Option[...] because maybe this is the first time the word appears, so there might not be an old count yet. None or Some(2)
    Some(newCount)
  }

  def main(args: Array[String]) {

    // Create Spark configuration and Streaming context
    val conf = new SparkConf().setMaster("local[8]").setAppName("StatefulNetworkWordCount")
    val ssc = new StreamingContext(conf, Seconds(5))

    // Checkpointing is required for updateStateByKey to maintain state
    ssc.checkpoint(".")

    // Create a DStream from socket
    val lines = ssc.socketTextStream("localhost", 9999)

    // Split each line into words
    val words = lines.flatMap(_.split(" "))

    // Map each word to (word, 1)
    val pairs = words.map(word => (word, 1))
    //pairs :
    // Batch_1("spark", 1), ("is", 1), ("great", 1), ("spark", 1)
    // Batch_2("spark", 1), ("streaming", 1)

    // Update the running count of each word
    val runningCounts = pairs.updateStateByKey[Int](updateFunction _)
    // updateStateByKey[Int]
    // ("spark",newValues: [1,1]), ("is",newValues: [1]), ("great",newValues: [1]) // Batch_1
    // ("spark",newValues: [1]), ("streaming",newValues: [1])
    //without the underscore, Scala might think you’re trying to call it right now.
    //With _, you pass the function as an argument to Spark.
    //[Int] tells Spark what type of state you are maintaining.
    // updateFunction(Seq(1,1), None) → Some(2)     // spark in batch 1
    //updateFunction(Seq(1), Some(2)) → Some(3)    // spark in batch 2

    // Print the current counts
    runningCounts.print()

    // Start streaming
    ssc.start()
    ssc.awaitTermination()
  }
}
//How to run
//Term 1: nc -lk 9999
//Term 2: java -jar stream-count.jar localhost 9999
// Type anything in Term 1 and you will see aggregate val in term 2
//-------------------
//Time: 1739400000000 ms
//-------------------
//(spark,3)
//(is,1)
//(cool,1)
//(streaming,1)



// <----------Full example of Spark Streaming with updateStateByKey()---------->




// Window Transformations
// | Operation, windowLength = Wlength                 | Description                                            |
// | ------------------------------------------------- | ------------------------------------------------------ |
// | window(WLength, slideInterval)                    | New DStream for data over the last windowLength sec    |
// | countByWindow(WLength, slideInterval)             | Counts total elements over the window                  |
// | reduceByWindow(func, WLength, slideInterval)      | Combines elements in each window with a reduce function|
// | reduceByKeyAndWindow(func, WLength, slideInterval)| Reduces by key across the window )                     |
// | countByValueAndWindow(WLength, slideInterval)     | count how many times each value appears over the window|  
// (without manually mapping to (value, 1) or providing a reduce function       
// When you don’t just want to see what happened right now — you want to see what happened in the last few minutes.
// countByValueAndWindow(WLength, slideInterval) count how many times each value appears (without manually mapping to (value, 1) or providing a reduce function 

// most common use case:
// reduceByKeyAndWindow(
//   func,              // how to combine values
//   windowLength,      // how far back to look
//   slideInterval,     // how often to move the window
//   [numTasks]         // (optional) how many parallel tasks
// )


pairs.reduceByKeyAndWindow((a, b) => a + b, Seconds(6), Seconds(2), 4)
// So every 2 seconds, Spark:
// Looks at all the words received in the last 6 seconds
// Adds up their counts
// Outputs the running totals
// Don't use the default partition, use 4 parallel tasks instead

// Every spark Actions
// | #  | Action                         | Description                                                       |
// | -- | ------------------------------ | ----------------------------------------------------------------- |
// | 1  | reduce(func)                   | Aggregates all elements in the RDD using the given function.      |
// | 2  | collect()                      | Returns all elements of the RDD as an array to the driver.        |
// | 3  | print()                        | Prints the first 10 elements of the RDD (for debugging).          |
// | 4  | count()                        | Returns the number of elements in the RDD.                        |
// | 5  | first()                        | Returns the first element in the RDD.                             |
// | 6  | take(n)                        | Returns the first n elements.                                     |
// | 7  | takeSample(boolean, num, seed?)| Returns a random sample of num elements; optional replacement.    |
// | 8  | takeOrdered(n)                 | Returns the smallest n elements in ascending order.               |
// | 9  | top(n)                         | Returns the largest n elements (opposite of takeOrdered).         |
// | 10 | countByKey()                   | Counts occurrences of each key in a (K, V) RDD.                   |
// | 11 | saveAsTextFile(path)           | Saves RDD elements as text files (in partitions).                 |
// | 12 | saveAsObjectFile(path)         | Saves RDD as serialized Java objects (binary).                    |
// | 13 | foreach(func)                  | Runs functions on each element in the RDD (executed on workers).  |
// | 14 | saveAsHadoopFiles()            | Saves RDD as Hadoop-compatible files.                             |
// | 15 | foreachPartition(func)         | Runs functions on each partition in the RDD (executed on workers).|
// | 16 | foreachRDD(func)               | Runs functions on each RDD in a DStream (for streaming data).     |

// Why foreachRDD is special - gives you full control of how to send data to an external system.
// foreachRDD runs on driver, once per RDD (batch) e.g. Batch_1: [(a, 10), (b, 5), (c, 8), (d, 12)], Partition_1 (a,b), Partition_2 (c,d)
// foreach runs on workers, create connection 4 times (once per record) 
// foreachPartition runs on workers, create connection 2 times (once per partition) 
dstream.foreachRDD { rdd =>
  // val connection = createNewConnection()  
  // Wrong to execute at the driver 
  // .foreach on an RDD runs on worker nodes -> bad performance
  // create the connection inside the worker, not the driver
  rdd.foreach { record =>
    val connection = createNewConnection()  // Right to execute at the worker // e.g. TCP, DB, etc.
    connection.send(record)
  }
}
// Optimize The goal is to send processed records from Spark to an external system —like a database, dashboard, or web service.
// do it efficiently, without wasting time opening too many connections.
// Bad: create the connection at the driver (outside foreachRDD) → only one connection for all workers → bottleneck
// Bad: create the connection inside rdd.foreach → many connections (one per record) → overhead
// Good: create the connection inside rdd.foreachPartition → one connection per partition → balanced

// | Operation                                         | Connections Created| Reused Across              | Overhead     |
// | ------------------------------------------------- | ------------------ | ------------------------ - | ------------ |
// | foreach + createNewConnection()                   | 1 per record       | ❌ none                    | ❌ very high |
// | foreachPartition + createNewConnection()          | 1 per partition    | ⚙️ no reuse between batches| ⚙️ moderate  |
// | foreachPartition + ConnectionPool.getConnection() | borrowed from pool | ✅ reused across batches   | ✅ very low  |

// BEST PRACTICE
dstream.foreachRDD { rdd =>
  rdd.foreachPartition { partitionOfRecords =>
    // val connection = createNewConnection()  // After use, it must be closed. (one per partition) → overhead
    val connection = ConnectionPool.getConnection()
    // Reuse connections objects efficiently across multiple batches, using a connection pool.
    // you borrow one from the pool, use it, and return it when finished.
    // So the system maintains a few pre-opened connections that can be reused across multiple Spark batches.
    partitionOfRecords.foreach(record => connection.send(record))
    ConnectionPool.returnConnection(connection)
  }
}


// Use persist if you don't want to recompute the RDD each time you use it.
val lines = ssc.socketTextStream("localhost", 9999)
val words = lines.flatMap(_.split(" "))
words.persist()
val wordCounts = words.map(x => (x, 1)).reduceByKey(_ + _)
val longWords = words.filter(_.length > 10)
// 🧠 Without persistence:
// Spark will re-split and re-process the lines twice (for both map and filter).
// 🧠 With persistence: Faster, less CPU work. 
// Because Spark keeps “words” in memory — both transformations reuse the same result instantly.
// Also In Spark Streaming, DStreams process continuous data. If have to finish operations that use previous batches, it must remember earlier RDDs, not to recompute them in different time.

// the wordCounts look like
// Batch_1: ("spark", 1), ("is", 1), ("great", 1), ("spark", 1) → ("spark", 2), ("is", 1), ("great", 1)



// Types of operations that use persistence automatically - don’t have to call .persist()
// reduceByWindow(func, windowLength, slideInterval)
// reduceByKeyAndWindow(func, windowLength, slideInterval)
// updateStateByKey(updateFunc) running totals or ongoing states across batches. So Spark keeps the old state RDDs alive in memory.


//Checkpointing
// If your computer crashes 💥 or the JVM restarts 🌀, or the driver node fails? 💻
// So Spark Streaming uses checkpointing to saves some information to reliable storage (like HDFS or a local directory)

Metadata checkpointing(save for the future, save recipe)
Metadata checkpointing saves Configuration, DStream operations and  incomplete Batches, So Spark can restart the app logic from the incomplete Batches correctly. 
// So after a crash, Spark uses this metadata to rebuild your StreamingContext exactly as before.
val ssc = new StreamingContext(conf, Seconds(5))
ssc.checkpoint("hdfs://namenode:8020/spark/checkpoint/")
// so when you restart
val ssc = StreamingContext.getOrCreate("hdfs://namenode:8020/spark/checkpoint/", createStreamingContext)

Data checkpointing(save for the history, save data)
Data checkpointing saves RDD data (the actual processed data in the code) to reliable storage. So Spark can continue computing from the last state 
// This is crucial for:
// Stateful operations like updateStateByKey
// Windowed operations like reduceByWindow
// Because those operations depend on past batches —
// if those get lost, your computation chain breaks.
// e.g.
def updateFunction(newValues: Seq[Int], runningCount: Option[Int]): Option[Int] = {
  Some(runningCount.getOrElse(0) + newValues.sum)
}
val runningCounts = pairs.updateStateByKey[Int](updateFunction _)
ssc.checkpoint("file:///tmp/spark-checkpoint")
// Spark keeps track of runningCount (the state).
// Every few batches, Spark writes that state to disk (the checkpoint).
// If Spark crashes, it reloads the last saved state instead of starting from zero.
// don't use metadata checkpointing here, because it won't save the RDD data needed for stateful operations.
// you also don't want to recompute from Batch_1 to Batch_999 every time you restart.
//runningCounts is not a normal Scala variable holding a map of values. It’s a DStream object.
//Each time interval, Spark produces a new RDD inside that DStream that holds the current state snapshot.
// You can’t just println(runningCounts) and expect to see the data, instead, you must trigger an action, like: runningCounts.print()


import org.apache.spark._
import org.apache.spark.streaming._
import org.apache.spark.streaming.StreamingContext._
object NetworkWordCountWithCheckpoint {

  def main(args: Array[String]): Unit = {
    // Define checkpoint directory (HDFS, S3, or local path)
    val checkpointDirectory = "file:///tmp/spark-checkpoint"
    // Function to create and setup a new StreamingContext
    def functionToCreateContext(): StreamingContext = {
      val conf = new SparkConf().setAppName("NetworkWordCountCheckpoint").setMaster("local[*]")
      val ssc = new StreamingContext(conf, Seconds(5))
      // Set checkpoint directory
      ssc.checkpoint(checkpointDirectory)
      // Create DStream from a TCP source (e.g., nc -lk 9999)
      val lines = ssc.socketTextStream("localhost", 9999)
      // Transformations
      val words = lines.flatMap(_.split(" "))
      val pairs = words.map(word => (word, 1))
      // Stateful transformation (to show why checkpointing matters)
      val runningCounts = pairs.updateStateByKey[Int]((newValues, runningCount) => {
        val newCount = runningCount.getOrElse(0) + newValues.sum
        Some(newCount)
      })
      // Print the running word counts
      runningCounts.print()
      // Return the StreamingContext
      ssc
    }
    // Get StreamingContext from checkpoint data or create a new one
    val context = StreamingContext.getOrCreate(checkpointDirectory, functionToCreateContext _)

    // 🧩 Additional setup code that must run every time
    // This part executes whether the context is new or restored
    // Example 1: Reconnect to a database
    val dbConnection = connectToDatabase("jdbc:mysql://localhost:3306/words")
    // Example 2: Attach a custom streaming listener (for metrics or logging)
    context.addStreamingListener(new CustomStreamingListener())
    // Example 3: Maybe clean up old output folders
    cleanOldOutputFiles("/tmp/output")

    // Start the streaming computation
    context.start()
    context.awaitTermination()
  }
}



// <----- Launching with spark submit ------->
./bin/spark-submit \
  --class <main-class> \
  --master <master-url> \
  --deploy-mode <deploy-mode> \
  --conf <key>=<value> \
  <application-jar> \
  [application-arguments]


[hadoop@ip192-168 ]$ spark-submit \
  --class Streaming.count.WordCount \ 
  --master yarn \ //Or local[*] runs locally on your Mac, using all CPU cores (*)
  --deploy-mode client \
  --conf spark.executor.memory=2g \ //#Each executor gets 2 GB RAM.
  my_wordcountAPP.jar \
  /user/hadoop/input.txt /user/hadoop/data/output //# arg(1) and arg(2)

