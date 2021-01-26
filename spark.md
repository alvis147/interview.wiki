# spark相关

## 1. spark 宽窄依赖
窄依赖：多对一 宽依赖：一对多
相对于宽依赖，窄依赖对优化很有利：1.宽依赖往往对应的是shuffle操作，需要在运行过程中将同一个父RDD的分区传入到不通的子RDD分区，这个可能涉及多个节点之间的数据传输。窄依赖的每个父rdd的分区只会传入到一个子rdd分区中，通常可以在同一个节点内完成转换。 
2.rdd分区丢失（某个节点故障）时，spark会对数据进行重算。对于窄依赖，只需要重算和子rdd对应的父rdd分区即可，所以这个重算对于数据的利用率时100%。而宽依赖，重算的父rdd对应多个子rdd分区，所以实际上重算的父rdd有一部分数据对应子rdd的其他未丢失分区，也就是多余计算量。且宽依赖中子rdd分区通常来自于多个父rdd分区，极端情况所有父rdd分区都要重新计算。

如果父类RDD有很多的分区，而子类RDD只有一个分区，我们可以使用repartition或者coalesce算子来实现该效果，请问，这种实现是宽依赖？还是窄依赖？ 窄依赖
父类每个分区内都只有一个数据，毫无疑问，这些数据都会被唯一地指定到子类的某个分区内，这是窄依赖？还是宽依赖？ 
把握住根本之处，就是父RDD中分区内的数据，是否在子类RDD中也完全处于一个分区，如果是，窄依赖，如果不是，宽依赖

## 2.spark的map和flatMap区别
map()是将函数用于RDD中的每个元素，将返回值构成新的RDD。
flatmap()是将函数应用于RDD中的每个元素，将返回的迭代器的所有内容构成新的RDD,这样就得到了一个由各列表中的元素组成的RDD,而不是一个列表组成的RDD
faltmap = map + flatten

##  3.spark对比mapreduce
相同之处是两者都用mr模型来进行并行计算
**最大的不同在于。spark可以将某个特定的且反复使用的数据集的迭代算法高效运行。**
对于mr来说，一次数据过程包含从共享文件系统读取数据、进行计算、完成计算、写入计算结果到共享存储中，在计算过程中，不同计算节点保持高度并行。这样的数据流模型使得那些需要反复使用一个特定数据集的迭代算法无法高效地运行。

**架构方面，mr是多进程模型，spark多线程模型**。
多进程模型便于细粒度控制每个任务占用的资源，但会消耗较多的启动时间，不适合运行低延迟类型的作业，这是MapReduce广为诟病的原因之一。而多线程模型则相反，该模型使得Spark很适合运行低延迟类型的作业。
多线程模型，每个worker节点运行一个或多个executor服务，每个task作为线程运行在executor中，task间可共享资源

**速度方面**：spark把中间计算结果存放在内存中，减少迭代过程中的数据落地，能够实现数据高效共享，迭代运算效率高；当然也有部分计算基于磁盘，比如Shuffle，但是其大量Transformation操作，比如单纯的map或者filter等操作可以直接基于内存进行pipeline操作。mapreduce中的计算中间结果是保存在磁盘上的，产生了大量的I/O操作,效率很低。

**容错方面**：spark容错性高，因为支持DAG(有向无环图)图的分布式，也叫spark有血缘机制，在计算过程中如果出现问题造成数据丢失,系统不用重新计算,只需要根据血缘关系找到最近的中间过程数据进行计算,而且基于内存的中间数据存储增加了再次使用的读取的速度

**功能**：hadoop只提供了map和reduce两种操作，spark提供的操作类型有很多，大致分为转换和行动操作两大类。转换操作包括：map,filter,flatmap,sample,groupbykey,reducebykey,union,join,cogroup,mapvalues,sort,partitionby等多种操作，行动操作包括：collect,reduce,lookup和save等操作。此外spark还提供了一系列技术组件，可以一站式的完成大数据领域的离线批处理

**有一个误区，Spark 是基于内存的计算，所以快，这不是主要原因**，要对数据做计算，必然得加载到内存，Hadoop 也是如此，只不过 Spark 支持将需要反复用到的数据给 Cache 到内存中，减少数据加载耗时，所以 Spark 跑机器学习算法比较在行。

spark是粗粒度资源申请，也就是当提交spark application的时候，application会将所有的资源申请完毕，如果申请不到资源就等待，如果申请到资源才执行application，task在执行的时候就不需要自己去申请资源，task执行快，当最后一个task执行完之后task才会被释放。优点是执行速度快，缺点是不能使集群得到充分的利用
MapReduce是细粒度资源申请，当提交application的时候，task执行时，自己申请资源，自己释放资源，task执行完毕之后，资源立即会被释放，task执行的慢，application执行的相对比较慢。优点是集群资源得到充分利用，缺点是application执行的相对比较慢。

hadoop的一个作业是一个job。job分为map task和reduce task，每个task都是在自己的进程中运行的。当task结束时，进程也就结束了。
spark用户提交的任务是一个applciation，对应一个sparkcontext，app中存在多个job。每触发一次action操作就会产生一个job。这些job可以并行或者串行执行。每个job中有多个stage，stage是shuffle过程中DAGscheduler通过rdd之间的依赖关系划分job而来。每个stage里有多个task，组成taskset 由taskScheduler分发到各个executor中执行。executor的生命周期和app是一样的，即使没有job运行也是存在的，所以task可以快速启动读取内存进行计算。

## 4.Spark任务执行流程
1.构建spark application的运行环境（启动sparkcontext），sparkcontext向资源管理器（如yarn）注册并申请运行executor资源
2.资源管理器分配executor资源并启动backend。executor运行情况将随着心跳发送到资源管理器。
3.sparkcontext构建成dag图，将dag图分解成stage。并把taskset发送给task scheduler。executor向sc申请task。
4.task scheduler将task发放给executor运行同时sc将应用程序代码发放给executor。
5.task在execurot上运行，运行完比释放所有资源。
![spark-process](https://github.com/alvis147/interview/blob/main/image/spark-processor.jpg)

## 5.Spark有哪些算子，列举几个你熟悉的？
从大方向来说，Spark 算子大致可以分为以下两类:
Transformation 变换/转换算子：这种变换并不触发提交作业，完成作业中间过程处理。延迟计算，需要等到有 Action 操作的时候才会真正触发运算。
Action 行动算子：这类算子会触发 SparkContext 提交 Job 作业。

https://blog.csdn.net/dream0352/article/details/62229977

从小方向来说，Spark 算子大致可以分为以下三类:
1）Value数据类型的Transformation算子，这种变换并不触发提交作业，针对处理的数据项是Value型的数据。
> 输入分区与输出分区一对一型：map flatmap mapPartitions 

2）Key-Value数据类型的Transfromation算子，这种变换并不触发提交作业，针对处理的数据项是Key-Value型的数据对。
3）Action算子，这类算子会触发SparkContext提交Job作业。

## 6.hadoop和spark的shuffle相同和差异
1. 从 high-level 的角度来看，两者并没有大的差别。 都是将 mapper（Spark 里是 ShuffleMapTask）的输出进行 partition，不同的 partition 送到不同的 reducer（Spark 里 reducer 可能是下一个 stage 里的 ShuffleMapTask，也可能是 ResultTask）。Reducer 以内存作缓冲区，边 shuffle 边 aggregate 数据，等到数据 aggregate 好以后进行 reduce() （Spark 里可能是后续的一系列操作）。
2. 从 low-level 的角度来看，两者差别不小。 Hadoop MapReduce 是 sort-based，进入 combine() 和 reduce() 的 records 必须先 sort。这样的好处在于 combine/reduce() 可以处理大规模的数据，因为其输入数据可以通过外排得到（mapper 对每段数据先做排序，reducer 的 shuffle 对排好序的每段数据做归并）。目前的 Spark 默认选择的是 hash-based，通常使用 HashMap 来对 shuffle 来的数据进行 aggregate，不会对数据进行提前排序。如果用户需要经过排序的数据，那么需要自己调用类似 sortByKey() 的操作；如果你是Spark 1.1的用户，可以将spark.shuffle.manager设置为sort，则会对数据进行排序。在Spark 1.2中，sort将作为默认的Shuffle实现
3. 从实现角度来看，两者也有不少差别。 Hadoop MapReduce 将处理流程划分出明显的几个阶段：map(), spill, merge, shuffle, sort, reduce() 等。每个阶段各司其职，可以按照过程式的编程思想来逐一实现每个阶段的功能。在 Spark 中，没有这样功能明确的阶段，只有不同的 stage 和一系列的 transformation()，所以 spill, merge, aggregate 等操作需要蕴含在 transformation() 中。
如果我们将 map 端划分数据、持久化数据的过程称为 shuffle write，而将 reducer 读入数据、aggregate 数据的过程称为 shuffle read。那么在 Spark 中，问题就变为怎么在 job 的逻辑或者物理执行图中加入 shuffle write 和 shuffle read 的处理逻辑？以及两个处理逻辑应该怎么高效实现？ 
Shuffle write由于不要求数据有序，shuffle write 的任务很简单：将数据 partition 好，并持久化。之所以要持久化，一方面是要减少内存存储空间压力，另一方面也是为了 fault-tolerance。
## 7.spark 如何防止内存溢出
1. driver端的内存溢出
> 可以增大driver的内存参数：spark.driver.memory (default 1g)（这个参数用来设置Driver的内存。在Spark程序中，SparkContext，DAGScheduler都是运行在Driver端的。对应rdd的Stage切分也是在Driver端运行，如果用户自己写的程序有过多的步骤，切分出过多的Stage，这部分信息消耗的是Driver的内存，这个时候就需要调大Driver的内存。）
2. map过程产生大量对象导致内存溢出
> 这种溢出的原因是在单个map中产生了大量的对象导致的，例如：rdd.map(x=>for(i <- 1 to 10000) yield i.toString)，这个操作在rdd中，每个对象都产生了10000个对象，这肯定很容易产生内存溢出的问题。针对这种问题，在不增加内存的情况下，可以通过减少每个Task的大小，以便达到每个Task即使产生大量的对象Executor的内存也能够装得下。具体做法可以在会产生大量对象的map操作之前调用repartition方法，分区成更小的块传入map。例如：rdd.repartition(10000).map(x=>for(i <- 1 to 10000) yield i.toString)。面对这种问题注意，不能使用rdd.coalesce方法，这个方法只能减少分区，不能增加分区，不会有shuffle的过程。
3. 数据不平衡导致内存溢出
> 数据不平衡除了有可能导致内存溢出外，也有可能导致性能的问题，解决方法和上面说的类似，就是调用repartition重新分区。这里就不再累赘了
4. shuffle后内存溢出
> shuffle内存溢出的情况可以说都是shuffle后，单个文件过大导致的。在Spark中，join，reduceByKey这一类型的过程，都会有shuffle的过程，在shuffle的使用，需要传入一个partitioner，大部分Spark中的shuffle操作，默认的partitioner都是HashPatitioner，默认值是父RDD中最大的分区数,这个参数通过spark.default.parallelism控制(在spark-sql中用spark.sql.shuffle.partitions) ， spark.default.parallelism参数只对HashPartitioner有效，所以如果是别的Partitioner或者自己实现的Partitioner就不能使用spark.default.parallelism这个参数来控制shuffle的并发量了。如果是别的partitioner导致的shuffle内存溢出，就需要从partitioner的代码增加partitions的数量。
5. standalone模式下资源分配不均匀导致内存溢出
> 在standalone的模式下如果配置了--total-executor-cores 和 --executor-memory 这两个参数，但是没有配置--executor-cores这个参数的话，就有可能导致，每个Executor的memory是一样的，但是cores的数量不同，那么在cores数量多的Executor中，由于能够同时执行多个Task，就容易导致内存溢出的情况。这种情况的解决方法就是同时配置--executor-cores或者spark.executor.cores参数，确保Executor资源分配均匀

## 8.一个spark相关问题
厂内环境noamndy 45g executor就能过，社区yarn从executor memory 45 -> 60 → 100，还是始终显示报错 container 内存超过限制
实际是spark调度方式不一样，spark on normandy，container是大框限制，即允许超发，当宿主机有内存余量时，matrix container可以抢占内存来使用，减少作业失败率。
社区yarn 的 container 是小框限制，如果当前container使用内存超过配置的内存，nodemanager 的 monitor 会 kill 当前 container，不允许超发。
查看具体的yarn container日志，没有 java heap oom 相关的日志，所以应该不是heap内存不足导致的，所以调整调大 spark.yarn.executor.memoryOverhead。
spark.yarn.executor.memoryOverhead 时 堆外内存，是jvm自身的开销，当大量shuffle时，可能会不足。
此外，调用了rdd persist进行 rdd复用，unpersist的时候是异步的，也就不等待删除缓存，就继续执行，容易造成垃圾回收缓慢，内存不够用的情况。所以改成了 unpersist (blocking = true)

## 9.简单说一下hadoop和spark的shuffle过程
hadoop：map端保存分片数据，通过网络收集到reduce端
spark：spark的shuffle实在dagscheduler划分stage的时候产生的。taskschedule要分发stage到各个worker的executor，减少shuffle可以提高性能

## 10.partition和block的关联
hdfs中的block是分布式存储的最小单元，等分，可以设置冗余，这样设计有一部分磁盘空间的浪费，但是争气的block大小，便于快速找到、读取对应的内容
spark中的partition是rdd的最小单元，rdd是由分布在各个节点上的partition组成的
partition是指的spark在计算过程中，生产的数据在计算空间内的最小单元。
同一份数据（rdd）的partition大小不一，数量不定，是根据applicaiton里的算子和最初读入的数据分块数量决定
block位于存储空间，partition位于计算空间。是从2个不同的角度去看数据