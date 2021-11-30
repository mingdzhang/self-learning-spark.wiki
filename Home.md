Welcome to the self-learning-spark wiki!

Spark version: 2.4.8_2.11

![](https://images2018.cnblogs.com/blog/828460/201807/828460-20180727103616183-1650587691.png)

组件:

* Driver: 运行应用的main()函数并创建SparkContext
* SparkContext: 整个应用的上下文, 控制应用的生命中期
* RDD: Spark的基础计算单元, 一组RDD可形成执行的有向无环图RDD Graph
* DAG Scheduler: 根据作业构建基于Stage的DAG, 并提交Stage给TaskScheduler
* TaskScheduler: 将任务分发给Executor执行
* SparkEnv: 线程级别的上下文, 存储运行时的重要组件的引用
* Cluster Manager: 在Standlone模式中为Master主节点, 控制整个集群, 监控worker. 在YARN模式为ResourceManager
* Worker: 从节点, 负责控制计算节点, 启动Executor或者Driver. 在YARN模式为NodeManager, 负责计算节点的控制
* Executor: 执行器, 在worker node上执行任务的组件 用于启动线程池执行任务. 每个应用拥有独立的一组Executor


***

> spark submit 参数说明

* --spark.driver.cores: 默认值1, driver程序运行需要的cpu内核数. 一般情况下, 都以executor作为多线程, 此时设置大于1无意义; 只有当multi-threaded application时, 设置多个才有意义.

* --driver-memory: 默认值1g, driver内存大小, 一般没有广播变量时, 设置4G足够, 如果有广播变量, 视情况而定. 当在application中对RDD做collect或者take使得计算比较耗时, 需要相应设置(不推荐全局变量). 

* **--executor-memory**: 默认值1g, 每个executor的内存, 正常情况下4G足够, 如果有大批量数据时可以多申请些.

* **--executor-cores**: 默认值1, 每个executor内的核数, 即每个executor中的任务task数, 设置为n, 则n个task共享上面设置的内存. 每个executor同时执行5个task时HDFS的写吞吐量是最好的, 设置为1会导致无法运行多个task.

* **--num-executors**: 默认值2, 总计申请的executor数量, 普通任务十几个或者几十个足够, 若是百G或者上T海量数据时可申请100/200等.

* --spark.default.parallelism: 默认值200, Spark作业默认500-1000个比较合适, 如果不设置, spark会根据底层HDFS的block数量设置task的数量, 这样会导致并行度偏少, 资源利用不充分. 该参数设置为num-executors * executor-cores的2-3倍比较合适.

* --spark.dynamicAllocation.enabled: 默认值false, 表示关闭动态资源分配功能, 开启后executors的数量初始值是num-executors设置的值.

* --spark.shuffle.service.enabled: 默认值false, 表示在NodeManager上关闭shuffle功能, 只有此配置和spark.dynamicAllocation.enabled都开启时的时候, 动态资源分配功能在能生效.

* --spark.dynamicAllocation.maxExecutors: 默认值无, 最大使用的executor数, 设置此项可以防止资源爆炸

* --spark.dynamicAllocation.minExecutors: 默认值0, 最少保留的executor数


***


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
