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
