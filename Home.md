Welcome to the self-learning-spark wiki!

Spark version: 2.4.8_2.11

RDD

> map & mapPartitions 的区别？
```scala
def map[U: ClassTag](f: T => U): RDD[U] = withScope {
    val cleanF = sc.clean(f)
    new MapPartitionsRDD[U, T](this, (context, pid, iter) => iter.map(cleanF))
}
```
```scala
def mapPartitions[U: ClassTag](f: Iterator[T] => Iterator[U], preservesPartitioning: Boolean = false): RDD[U] = withScope {
    val cleanedF = sc.clean(f)
    new MapPartitionsRDD(
      this,
      (context: TaskContext, index: Int, iter: Iterator[T]) => cleanedF(iter),
      preservesPartitioning)
}
```
二者最终都是返回 MapPartitionsRDD, 区别是map是`iter.map(cleanF)`而mapPartitions是`cleanedF(iter)`,  
一个是迭代器执行函数, 一个函数执行迭代器, map是每一行处理一次, mapPartitions是每个分区处理一次.

***

SparkSQL

> 函数
* lit(): 创建常量值列

* 