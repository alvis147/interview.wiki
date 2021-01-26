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
最大的不同在于。spark可以将某个特定的且反复使用的数据集的迭代算法高效运行。
对于mr来说，一次数据过程包含从共享文件系统读取数据、进行计算、完成计算、写入计算结果到共享存储中，在计算过程中，不同计算节点保持高度并行。这样的数据流模型使得那些需要反复使用一个特定数据集的迭代算法无法高效地运行。
架构方面，mr是多进程模型，spark多线程模型。多进程模型便于细粒度控制每个任务占用的资源，但会消耗较多的启动时间，不适合运行低延迟类型的作业，这是MapReduce广为诟病的原因之一。而多线程模型则相反，该模型使得Spark很适合运行低延迟类型的作业。
多线程模型，每个worker节点运行一个或多个executor服务，每个task作为线程运行在executor中，task间可共享资源
速度方面：spark把中间计算结果存放在内存中，减少迭代过程中的数据落地，能够实现数据高效共享，迭代运算效率高；当然也有部分计算基于磁盘，比如Shuffle，但是其大量Transformation操作，比如单纯的map或者filter等操作可以直接基于内存进行pipeline操作。mapreduce中的计算中间结果是保存在磁盘上的，产生了大量的I/O操作,效率很低。
容错方面：spark容错性高，因为支持DAG(有向无环图)图的分布式，也叫spark有血缘机制，在计算过程中如果出现问题造成数据丢失,系统不用重新计算,只需要根据血缘关系找到最近的中间过程数据进行计算,而且基于内存的中间数据存储增加了再次使用的读取的速度
功能：hadoop只提供了map和reduce两种操作，spark提供的操作类型有很多，大致分为转换和行动操作两大类。转换操作包括：map,filter,flatmap,sample,groupbykey,reducebykey,union,join,cogroup,mapvalues,sort,partitionby等多种操作，行动操作包括：collect,reduce,lookup和save等操作。此外spark还提供了一系列技术组件，可以一站式的完成大数据领域的离线批处理

有一个误区，Spark 是基于内存的计算，所以快，这不是主要原因，要对数据做计算，必然得加载到内存，Hadoop 也是如此，只不过 Spark 支持将需要反复用到的数据给 Cache 到内存中，减少数据加载耗时，所以 Spark 跑机器学习算法比较在行。

spark是粗粒度资源申请，也就是当提交spark application的时候，application会将所有的资源申请完毕，如果申请不到资源就等待，如果申请到资源才执行application，task在执行的时候就不需要自己去申请资源，task执行快，当最后一个task执行完之后task才会被释放。优点是执行速度快，缺点是不能使集群得到充分的利用
MapReduce是细粒度资源申请，当提交application的时候，task执行时，自己申请资源，自己释放资源，task执行完毕之后，资源立即会被释放，task执行的慢，application执行的相对比较慢。优点是集群资源得到充分利用，缺点是application执行的相对比较慢。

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