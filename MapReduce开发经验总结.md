## 一、关于Hive的使用：
   * 日常开发中，尤其大数据工程师对于Hive颇多接触，Hive作为数据仓库根据分区（partition）存储数据，HiveQL开发高效简洁，这是Hive产生的主要原因，让不熟悉Java等编程语言的数据分析师可以使用擅长的类SQL语句检索数据信息。HiveQL应用可以参考apache文档（https://cwiki.apache.org/confluence/display/Hive），这里着重介绍一下Java Mapreduce直接访问Hive仓库源数据的情况。
   * Hive源数据存储于HDFS的Hive仓库（warehouse）路径下，文件是gz的压缩格式。Mapreduce FileInputFormat类读取文件是默认是不会对原始文件进行切分，如此map的数量就会取决于gz文件的个数。一般而言，Hive仓库大多是按照一定的时间级别定时导入的，gz文件个数不会很多，这样map数量也就会相对较少，显然没有充分利用到Hadoop集群高并行的性能优势。
   * 解决方式，gz文件解析产生文本文件，在mapreduce job中设置map分块大小，在集群性能允许条件下更多map同时处理。
## 二、关于Hbase的使用：


