## 一、关于Hive的使用：
   * 日常开发中，尤其大数据工程师对于Hive颇多接触，Hive作为数据仓库根据分区（partition）存储数据，HiveQL开发高效简洁，这是Hive产生的主要原因，让不熟悉Java等编程语言的数据分析师可以使用擅长的类SQL语句检索数据信息。HiveQL应用可以参考apache文档（https://cwiki.apache.org/confluence/display/Hive），这里着重介绍一下Java Mapreduce直接访问Hive仓库源数据的情况。
   * Hive源数据存储于HDFS的Hive仓库（warehouse）路径下，文件是gz的压缩格式。Mapreduce FileInputFormat类读取文件是默认是不会对原始文件进行切分，如此map的数量就会取决于gz文件的个数。一般而言，Hive仓库大多是按照一定的时间级别定时导入的，gz文件个数不会很多，这样map数量也就会相对较少，显然没有充分利用到Hadoop集群高并行的性能优势。
   * 解决方式，gz文件解析产生文本文件，在mapreduce job中设置map分块大小，在集群性能允许条件下更多map同时处理。
## 二、关于Hbase的使用，参看文档https://hbase.apache.org/book.html：
   * Hbase属于NoSql类型数据库，相较于传统类型的数据库，更适用于行列稀疏的数据存储，并且Hbase做过查询检索的优化，一般可以在秒级别返回数据查询结构。Hbase属于Hadoop生态一部分，Mapreduce可以利用集群性能过滤处理存放于Hbase中的大规模数据。
   * Hbase数据会根据rowkey进行裂表，将一张表数据分裂成多个region。region是部分数据保存开始和结束rowkey等信息，可以确定自己的数据范围。具体参考org.apache.hadoop.hbase.HRegionInfo源代码。涉及到实际工程中的裂表，对于开发着而言最为重要的当属rowkey的涉及问题。rowkey设计好坏影响到表的分裂，是否会产生热点。Hbase分表算法包括IncreasingToUpperBoundRegionSplitPolicy，ConstantSizeRegionSplitPolicy，DelimitedKeyPrefixRegionSplitPolicy，KeyPrefixRegionSplitPolicy等，具体实现这里不多叙述，可以参看官方文档或者源代码。
   * 我们这里讨论如何设计rowkey，官方（https://hbase.apache.org/book.html#rowkey.design）给出三种设计建议分别是Salting、Hashing和Reversing the Key。Salting是在rowkey前加入随机的数据，将数据随机分配到指定的region中；Reversing the Key将rowkey倒置把经常变化的部分放置在最前面，显然它与Salting可以避免热点产生，但是却牺牲了rowkey的字典顺序，相同开头的rowkey不会分配到相同的region上。Hashing是工程中最常用的处理rowkey的方法，通过对rowkey取哈希值，代替Salting中随机数据，保证相同的rowkey总是有相同的前缀字符，然后选择优化分区算法，相同的rowkey总是位于相同的region中。
   * 在实际关于用户信息系统中，我喜欢使用md5计算用户id和其他必要的信息产生rowkey，这样可以根据自己产品需求快速检索到某个用户符合某个属性的批量信息。



