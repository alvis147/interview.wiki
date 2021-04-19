## 1.简述一下hadoop的mapreduce编程模型
首先map task从本地文件系统读取数据，转换成key-value形式的键值对集合，使用的是hadoop内置的数据类型
将键值对集合输入mapper进行业务处理过程，将其转换成需要的key-value再输出
然后进行一个partition分区操作，默认使用的是hashpartiton，自定义分区的话重写getpartition方法
之后会对key进行sort排序，grouping分组操作将相同key的value合并分组输出
之后进行一个combine归约操纵，其实就是一个本地段的reduce预处理，以减小后面shuffle和reducer的工作量
reudce task会通过网络将各个数据收集进行reduce处理
最后将数据保存或者显示，结束整个job

![](https://github.com/alvis147/interview/blob/main/image/hadoop/hdfs-mr.png)

## 2.hadoop的架构
namenode管理文件系统的命名空间。命名空间树缓存在RAM，并持久化到fsimage本地文件中。edits日志记录打开、关闭等操作文件或目录的操作。

对于非ha集群。一个namenode和一个second namenode。当到达创建检查点时间或者edits日志大小达到限制，就开始创建检查点。（也可以在安全模式用savenamespace命令）
创建检查点的过程。首先snn请求nn停止使用edits文件。暂时将新的写操作记录到一个新的问题。然后获取nn上的fsimage和edits文件。snn将fsimage载入内存，执行edites中的操作，创建新的fsimage。snn将新的fsimage发给nn。nn用新接收的fsimage替换旧的，用最开始写的新edits文件替换旧的。更新检查点时间。
![](https://github.com/alvis147/interview/blob/main/image/hadoop/hdfs-ha.png)

对于ha集群，一个active nn和一个standby namenode。 dn会将心跳和block汇报信息同时发给两个nn。dn直接收来在active nn的文件读写操作指令。为了保证两个nn状态同步， 他们都与journalnode进程单独通信。当active nn执行任何命名空间修改时，都会持久化的记录到jn中。snn可以从jn中读取。发生故障转移时，snn将确保将自己变更为active之前已经从jn读取所有编辑内容。jn是奇数个。zk负责保证在active nn失效时，转换状态。

## 3.hdfs的读写流程
**读流程**
client通过filesystem对象的open方法打开要读取的文件。这个方法通过rpc调用namenode，获得每个文件的起止位置。对于每一个块，返回改块副本的datanode，根据与客户端的距离（网络拓扑结构）排序。远程调用返回一个支持文件定位的输入流对象 给客户端。 client对这个输入流调用read方法，连接最近的datanode，反复调用read方法将数据传到客户端。这样namenode只需要响应位置的请求（存储在内存中，非常高效）
![](https://github.com/alvis147/interview/blob/main/image/hdfs-read.png)

1、首先调用FileSystem对象的open方法，其实获取的是一个DistributedFileSystem的实例。
2、DistributedFileSystem通过RPC(远程过程调用)获得文件的第一批block的locations，同一block按照重复数会返回多个locations，这些locations按照hadoop拓扑结构排序，距离客户端近的排在前面。
3、前两步会返回一个FSDataInputStream对象，该对象会被封装成 DFSInputStream对象，DFSInputStream可以方便的管理datanode和namenode数据流。客户端调用read方 法，DFSInputStream就会找出离客户端最近的datanode并连接datanode.
4、数据从datanode源源不断的流向客户端。
5、如果第一个block块的数据读完了，就会关闭指向第一个block块的datanode连接，接着读取下一个block块。这些操作对客户端来说是透明的，从客户端的角度来看只是读一个持续不断的流。
6、如果第一批block都读完了，DFSInputStream就会去namenode拿下一批blocks的location，然后继续读，如果所有的block块都读完，这时就会关闭掉所有的流。

**写流程：**
client首先通过DistributedFileSystem的create方法指明一个预创建的文件的文件名。distributefilesystem再通过RPC调用向namenode申请创建一个新文件。nn检查是否存在同名文件以及权限，检查通过为该文件创建一个新的记录。返回一个fsdataoutputstream供客户端写入数据。这个流封装了一个dfsoutputstream用于处理nm和dn之间的通信。 客户段写数据的时候，dfsoutputstream将写入的数据分成包，放入一个中间队列，datastreamer从队列中取数据，同时向nn申请一个新的block来存放以及获取的数据，nn选择一系列合适的datanode构成一个管道线（pipeline）。datastreamer将数据流式的写入管道中的第一个dn，第一个dn再吧数据转到第二个。
同事，dfsoutputsreamer也维护着另一个中间队列-确认队列，确认队列中的包 只有在管道中的所有dn确认后才会移出确认队列。如果某个dn在写数据的时候挂掉了，将会执行：管道线关闭，所有确认队列上的数据被挪到数据队列的首部重新发送，确保管道中宕掉的dn下流的dn不会因为前者丢失数据包。 在正常运行的dn上的当前blcok做一个标志，这样宕掉的dn重启后，nm知道该dn上哪个block是刚才留下的局部损坏block，从而把它删除。
已经当掉的dn被移除，未写完的block其他数据继续写入到其他正常运行的dn中，此时nm知道这个block处于备份不足的状态，会安排一个新的replica。 只要有1个（默认最小）副本创建，就认为创建成功了。其余的副本会在后续异步创建。
写完数据后，client调用close方法，flush掉所有剩下的package到pipeline中。 等待这些package确认成功后，通知nn写入文件成功。
![](https://github.com/alvis147/interview/blob/main/image/hadoop/hdfs-write.png)

1.客户端通过调用 DistributedFileSystem 的create方法，创建一个新的文件。
2.DistributedFileSystem 通过 RPC（远程过程调用）调用 NameNode，去创建一个没有blocks关联的新文件。创建前，NameNode 会做各种校验，比如文件是否存在，客户端有无权限去创建等。如果校验通过，NameNode 就会记录下新文件，否则就会抛出IO异常。
3.前两步结束后会返回 FSDataOutputStream 的对象，和读文件的时候相似，FSDataOutputStream 被封装成 DFSOutputStream，DFSOutputStream 可以协调 NameNode和 DataNode。客户端开始写数据到DFSOutputStream,DFSOutputStream会把数据切成一个个小packet，然后排成队列 data queue。
4.DataStreamer 会去处理接受 data queue，它先问询 NameNode 这个新的 block 最适合存储的在哪几个DataNode里，比如重复数是3，那么就找到3个最适合的 DataNode，把它们排成一个 pipeline。DataStreamer 把 packet 按队列输出到管道的第一个 DataNode 中，第一个 DataNode又把 packet 输出到第二个 DataNode 中，以此类推。
5.DFSOutputStream 还有一个队列叫 ack queue，也是由 packet 组成，等待DataNode的收到响应，当pipeline中的所有DataNode都表示已经收到的时候，这时akc queue才会把对应的packet包移除掉。
6.客户端完成写数据后，调用close方法关闭写入流。
7.DataStreamer 把剩余的包都刷到 pipeline 里，然后等待 ack 信息，收到最后一个 ack 后，通知 DataNode 把文件标示为已完成。

**一些细节**
* 请求和应答是使用RPC的方式，客户端通过ClientProtocol与namenode通信，namenode和datanode之间使用DatanodeProtocol交互。在设计上，namenode不会主动发起RPC，而是响应来自客户端或 datanode 的RPC请求。客户端和datanode之间是使用socket进行数据传输，和namenode之间的交互采用nio封装的RPC
* HDFS有自己的序列化协议
* 在数据块传输成功后但客户端没有告诉namenode之前如果namenode宕机那么这个数据块就会丢失
* 在流式复制时，逐级传输和响应采用响应队列来等待传输结果。队列响应完成后返回给客户端
* 在流式复制时如果有一台或两台（不是全部）没有复制成功，不影响最后结果，只不过datanode会定期向namenode汇报自身信息。如果发现异常namenode会指挥datanode删除残余数据和完善副本。如果副本数量少于某个最小值就会进入安全模式

安全模式：Namenode启动后会进入一个称为安全模式的特殊状态。处于安全模式的Namenode是不会进行数据块的复制的。Namenode从所有的 Datanode接收心跳信号和块状态报告。块状态报告包括了某个Datanode所有的数据块列表。每个数据块都有一个指定的最小副本数。当Namenode检测确认某个数据块的副本数目达到这个最小值，那么该数据块就会被认为是副本安全(safely replicated)的；在一定百分比（这个参数可配置）的数据块被Namenode检测确认是安全之后（加上一个额外的30秒等待时间），Namenode将退出安全模式状态。接下来它会确定还有哪些数据块的副本没有达到指定数目，并将这些数据块复制到其他Datanode上

## 4.yarn的资源调度
client向rm申请资源，rm启动一个container，container中运行一个applicationManager。applicationManager找一个nm启动application master，计算任务需要的资源，app master 向 appmanager申请资源，rm 的 scheduler将资源封装后发给app master，app master 再分配到各个nm，各个nm收到资源后开始执行task，task将执行结果反馈给app master，app master再将结果反馈给app manager。
这样的结构就是资源双层调度模型，一层yarn实现，一层是具体的工作引擎实现，这样便于yarn和应用实现、优化、升级自己的调度策略

## 5.mr的shuffle
map端的shuffle。map端处理输入数据后产生中间结果。这个中间结果先写到内存缓冲区中（一个默认100m的字节数组）写入的过程中会进行分区（partition），写入数据达到阈值时，会将溢出的数据写到磁盘，这个过程是spill，写入前根据key进行sort和combine。整个map任务完成溢出写之后，对磁盘中所有的临时文件进行归并（merge）生成最终的输出文件。这个merge是吧spril文件中相同的partion合并，并再次sort。
reduce端的shuffle操作，就是不断的拉取当前job里每个map任务的结果，通过merge操作合并成一个分区相同的大文件。按照key进行sort，然后分组，分完组交给reduce处理。

mapreduce中，map阶段处理的数据如何传递给reduce阶段，是mapreduce框架中最关键的一个流程，这个流程就叫shuffle。shuffle: 洗牌、发牌——（核心机制：数据分区，排序，缓存）。具体来说：就是将maptask输出的处理结果数据，分发给reducetask，并在分发的过程中，对数据按key进行了分区和排序。

详细流程：
1、 maptask收集我们的map()方法输出的kv对，放到内存缓冲区中。2、 从内存缓冲区不断溢出本地磁盘文件，可能会溢出多个文件。3、 多个溢出文件会被合并成大的溢出文件。4、 在溢出过程中，及合并的过程中，都要调用partitoner进行分组和针对key进行排序。5、 reducetask根据自己的分区号，去各个maptask机器上取相应的结果分区数据。6、 reducetask会取到同一个分区的来自不同maptask的结果文件，reducetask会将这些文件再进行合并（归并排序）。7、 合并成大文件后，shuffle的过程也就结束了，后面进入reducetask的逻辑运算过程（从文件中取出一个一个的键值对group，调用用户自定义的reduce()方法）。

Shuffle中的缓冲区大小会影响到mapreduce程序的执行效率，原则上说，缓冲区越大，磁盘io的次数越少，执行速度就越快。缓冲区的大小可以通过参数调整, 参数：io.sort.mb 默认100M

MR比较慢的原因就是比较多的磁盘的输出，其次就是有大量的排序（默认是有排序的，排序的目的是为了分区和分组）

## 6.mr中map和redice的个数
task的map数量由splitSize来决定的
goalSize = totalSize / mapred.map.tasks(用户配置的map数量，没配置的话默认是1)
minSize = max {mapred.min.split.size, minSplitSize}
splitSize = max (minSize, min(goalSize, dfs.block.size))

一个task的reduce数量，由partition决定

## 7.一个mr题目
有网页url白名单A（1亿）和黑名单B（1亿），标记出数据源C（10亿）每条记录对应的名单情况。
输入：
path-A：url1 \t white
path-A：url2 \t white
path-B：url2 \t black
path-B：url3 \t black
path-C：url1
path-C：url3

输出：
url1 \t {'white': true, 'black': true}


## 8.shuffle和reduce阶段
1. copy
由于job的每一个map都会根据reduce(n)数将数据分成map 输出结果分成n个partition，所以map的中间结果中是有可能包含每一个reduce需要处理的部分数据的。所以，为了优化reduce的执行时间，hadoop中是等job的第一个map结束后，所有的reduce就开始尝试从完成的map中下载该reduce对应的partition部分数据，因此map和reduce是交叉进行的，其实就是shuffle。Reduce任务通过HTTP向各个Map任务拖取（下载）它所需要的数据（网络传输），Reducer是如何知道要去哪些机器取数据呢？一旦map任务完成之后，就会通过常规心跳通知应用程序的Application Master。reduce的一个线程会周期性地向master询问，直到提取完所有数据（如何知道提取完？）数据被reduce提走之后，map机器不会立刻删除数据，这是为了预防reduce任务失败需要重做。因此map输出数据是在整个作业完成之后才被删除掉的。
reduce进程启动数据copy线程(Fetcher)，通过HTTP方式请求maptask所在的TaskTracker获取maptask的输出文件。由于map通常有许多个，所以对一个reduce来说，下载也可以是并行的从多个map下载，那到底同时到多少个Mapper下载数据？？这个并行度是可以通过mapreduce.reduce.shuffle.parallelcopies(default5）调整。默认情况下，每个Reducer只会有5个map端并行的下载线程在从map下数据，如果一个时间段内job完成的map有100个或者更多，那么reduce也最多只能同时下载5个map的数据，所以这个参数比较适合map很多并且完成的比较快的job的情况下调大，有利于reduce更快的获取属于自己部分的数据。 在Reducer内存和网络都比较好的情况下，可以调大该参数；
reduce的每一个下载线程在下载某个map数据的时候，有可能因为那个map中间结果所在机器发生错误，或者中间结果的文件丢失，或者网络瞬断等等情况，这样reduce的下载就有可能失败，所以reduce的下载线程并不会无休止的等待下去，当一定时间后下载仍然失败，那么下载线程就会放弃这次下载，并在随后尝试从另外的地方下载（因为这段时间map可能重跑）。reduce下载线程的这个最大的下载时间段是可以通过mapreduce.reduce.shuffle.read.timeout（default180000秒）调整的。如果集群环境的网络本身是瓶颈，那么用户可以通过调大这个参数来避免reduce下载线程被误判为失败的情况。一般情况下都会调大这个参数，这是企业级最佳实战
1. mergesort
这里的merge和map端的merge动作类似，只是数组中存放的是不同map端copy来的数值。Copy过来的数据会先放入内存缓冲区中，然后当使用内存达到一定量的时候才spill磁盘。这里的缓冲区大小要比map端的更为灵活，它基于JVM的heap size设置。这个内存大小的控制就不像map一样可以通过io.sort.mb来设定了，而是通过另外一个参数 mapreduce.reduce.shuffle.input.buffer.percent（default 0.7f 源码里面写死了） 来设置，这个参数其实是一个百分比，意思是说，shuffile在reduce内存中的数据最多使用内存量为：0.7 × maxHeap of reduce task。JVM的heapsize的70%。内存到磁盘merge的启动门限可以通过mapreduce.reduce.shuffle.merge.percent（default0.66）配置。也就是说，如果该reduce task的最大heap使用量（通常通过mapreduce.admin.reduce.child.java.opts来设置，比如设置为-Xmx1024m）的一定比例用来缓存数据。默认情况下，reduce会使用其heapsize的70%来在内存中缓存数据。假设 mapreduce.reduce.shuffle.input.buffer.percent 为0.7，reducetask的max heapsize为1G，那么用来做下载数据缓存的内存就为大概700MB左右。这700M的内存，跟map端一样，也不是要等到全部写满才会往磁盘刷的，而是当这700M中被使用到了一定的限度（通常是一个百分比），就会开始往磁盘刷（刷磁盘前会先做sortMerge）。这个限度阈值也是可以通过参数 mapreduce.reduce.shuffle.merge.percent（default0.66）来设定。与map 端类似，这也是溢写的过程，这个过程中如果你设置有Combiner，也是会启用的，然后在磁盘中生成了众多的溢写文件。这种merge方式一直在运行，直到没有map端的数据时才结束，然后启动磁盘到磁盘的merge方式生成最终的那个文件