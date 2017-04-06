Welcome to the Sqoop_data_Spark_code- wiki!
Sqoop Import Denormalized Table
sqoop import --driver com.amazon.redshift.jdbc42.Driver
--connect jdbc:redshift://uw-bd220-w17.cldysp5pxxth.us-west-2.redshift.amazonaws.com:5439/dev
--username bigdata --password bigdata220W17 
-m 4 --target-dir sqoopFull</br> --as-parquetfile
--query 'SELECT d.*,p.manufacturer,p.department,p.brand,p.commodity_desc,p.sub_commodity_desc,p.curr_size_of_product,h.age_desc,h.marital_status_code,h.income_desc,h.homeowner_desc,h.hh_comp_desc,h.household_size_desc,h.kid_category_desc FROM transaction_data d 
JOIN product p on d.product_id = p.product_id 
LEFT JOIN hh_demographic h on d.household_key = h.household_key 
WHERE $CONDITIONS' 
--split-by d.household_key --map-column-java sales_value=Float
In [2]:
val df = spark.read.parquet("hdfs://localhost/user/root/sqoopFull")
df.printSchema()
root
 |-- household_key: integer (nullable = true)
 |-- basket_id: long (nullable = true)
 |-- day: integer (nullable = true)
 |-- product_id: integer (nullable = true)
 |-- quantity: integer (nullable = true)
 |-- sales_value: float (nullable = true)
 |-- store_id: integer (nullable = true)
 |-- retail_disc: string (nullable = true)
 |-- trans_time: integer (nullable = true)
 |-- week_no: integer (nullable = true)
 |-- coupon_disc: string (nullable = true)
 |-- coupon_match_disc: string (nullable = true)
 |-- manufacturer: string (nullable = true)
 |-- department: string (nullable = true)
 |-- brand: string (nullable = true)
 |-- commodity_desc: string (nullable = true)
 |-- sub_commodity_desc: string (nullable = true)
 |-- curr_size_of_product: string (nullable = true)
 |-- age_desc: string (nullable = true)
 |-- marital_status_code: string (nullable = true)
 |-- income_desc: string (nullable = true)
 |-- homeowner_desc: string (nullable = true)
 |-- hh_comp_desc: string (nullable = true)
 |-- household_size_desc: string (nullable = true)
 |-- kid_category_desc: string (nullable = true)

In [3]:
df.cache()
Out[3]:
[household_key: int, basket_id: bigint ... 23 more fields]
In [4]:
import org.apache.spark.sql.functions._
val recency = df.groupBy("household_key").agg(max(df("day")).as("recency"))
recency.show()
+-------------+-------+
|household_key|recency|
+-------------+-------+
|         2122|    711|
|         2142|    711|
|         1959|    671|
|         2366|    705|
|         1238|    704|
|         1088|    711|
|          833|    605|
|         1591|    708|
|         1580|    710|
|         1342|    678|
|         1829|    710|
|         1645|    666|
|          471|    710|
|          463|    711|
|          148|    699|
|          496|    652|
|         2387|    700|
|         1896|    710|
|         1990|    702|
|         2235|    705|
+-------------+-------+
only showing top 20 rows

In [8]:
val frequency = df.groupBy("household_key").agg(countDistinct(df("basket_id")).as("frequency"))
frequency.show()
+-------------+---------+
|household_key|frequency|
+-------------+---------+
|         2366|      168|
|         1088|       91|
|         1829|      320|
|         1580|      201|
|         1591|      111|
|          463|      587|
|         2142|      106|
|          496|       13|
|          833|       34|
|          471|       51|
|         2122|       12|
|         1959|      104|
|         1238|       51|
|          148|       55|
|         1645|        8|
|         1342|       12|
|         1896|      129|
|         1990|      131|
|         1025|       81|
|         1084|      225|
+-------------+---------+
only showing top 20 rows

+-------------+-----+
|household_key|count|
+-------------+-----+
|         2122|  158|
|         2142| 2488|
|         1959| 1591|
|         2366| 2023|
|         1238| 1787|
|         1088|  682|
|          833|  519|
|         1591| 1538|
|         1580| 1283|
|         1342|   32|
|         1829| 1730|
|         1645|   71|
|          471|  500|
|          463| 1387|
|          148|  380|
|          496|  123|
|         2387|  280|
|         1896| 1306|
|         1990| 1343|
|         2235|  834|
+-------------+-----+
only showing top 20 rows

In [6]:
val monetary = df.groupBy("household_key").agg(sum(df("sales_value")).as("monetary"))
monetary.show()
+-------------+--------+
|household_key|monetary|
+-------------+--------+
|         2122|   365.0|
|         2142|  6367.0|
|         1959|  4809.0|
|         2366|  4501.0|
|         1238|  3784.0|
|         1088|  1125.0|
|          833|  1710.0|
|         1591|  4142.0|
|         1580|  1204.0|
|         1342|   140.0|
|         1829|  5630.0|
|         1645|   259.0|
|          471|  1268.0|
|          463|  5066.0|
|          148|  1026.0|
|          496|   575.0|
|         2387|   730.0|
|         1896|  2709.0|
|         1990|  3946.0|
|         2235|  3346.0|
+-------------+--------+
only showing top 20 rows

In [14]:
val s = spark
import s.implicits._
val rfm = recency.as("r").join(frequency.as("f"), $"r.household_key" === $"f.household_key").join(monetary.as("m"),$"r.household_key" === $"m.household_key").select($"r.*", $"f.frequency", $"m.monetary").sort($"recency".desc, $"frequency".desc, $"monetary".desc)
rfm.cache()
rfm.show()
rfm.write.option("header", "true").csv("file:///tmp/out.csv")
+-------------+-------+---------+--------+
|household_key|recency|frequency|monetary|
+-------------+-------+---------+--------+
|         1510|    711|     1300|  8715.0|
|          900|    711|     1223| 14320.0|
|          762|    711|      886|  7555.0|
|         1901|    711|      852|  9347.0|
|         1467|    711|      835|  2277.0|
|         1228|    711|      797| 12415.0|
|          909|    711|      713| 10592.0|
|          956|    711|      621|  8832.0|
|          463|    711|      587|  5066.0|
|          957|    711|      576|  3008.0|
|         1058|    711|      563|  2680.0|
|         1419|    711|      524|  6233.0|
|         1379|    711|      509| 11690.0|
|          936|    711|      502|  6010.0|
|          707|    711|      498| 16740.0|
|          771|    711|      497|  5989.0|
|          631|    711|      483|  7720.0|
|          334|    711|      466|  3932.0|
|         1856|    711|      459|  3646.0|
|         1753|    711|      456|  2375.0|
+-------------+-------+---------+--------+
only showing top 20 rows

In [61]:
val homeowners = df.filter(df("homeowner_desc") === "Homeowner").select($"household_key").distinct
homeowners.show()
+-------------+
|household_key|
+-------------+
|         1829|
|         1896|
|         1990|
|         2235|
|          243|
|          392|
|          623|
|          540|
|         2393|
|         1650|
|         1352|
|         1618|
|           31|
|         2231|
|         2488|
|          808|
|          883|
|          879|
|          458|
|         2156|
+-------------+
only showing top 20 rows

In [59]:
val homeownersRfm = homeowners.join(rfm, homeowners("household_key") === homeowners("household_key")).select(rfm("*"))
homeownersRfm.show()
println(rfm.count)
println(homeowners.count)
println(homeownersRfm.count)
+-------------+-------+---------+--------+
|household_key|recency|frequency|monetary|
+-------------+-------+---------+--------+
|         1829|    710|      320|  5630.0|
|         1896|    710|      129|  2709.0|
|         1990|    702|      131|  3946.0|
|         2235|    705|       89|  3346.0|
|          243|    710|      250|  6795.0|
|          392|    709|      104|  9709.0|
|          623|    711|      124|  3509.0|
|          540|    707|       93|  2740.0|
|         2393|    708|       61|  3408.0|
|         1650|    705|      106|  1888.0|
|         1352|    711|      138|  4482.0|
|         1618|    711|       99|  3860.0|
|           31|    710|       69|  3872.0|
|         2231|    709|       94|  3629.0|
|         2488|    704|      119|  5228.0|
|          808|    711|      206|  1886.0|
|          883|    710|      352|  8973.0|
|          879|    704|       96|  2095.0|
|          458|    709|      127|  1396.0|
|         2156|    703|      108|  4708.0|
+-------------+-------+---------+--------+
only showing top 20 rows

2500
504
504
BONUS
In [7]:
import org.apache.spark.sql.types.DoubleType
val rfmCasted = rfm.select($"household_key", $"recency".cast(DoubleType), $"frequency".cast(DoubleType),$"monetary")
In [8]:
rfmCasted.cache()
Out[8]:
[household_key: int, recency: double ... 2 more fields]
In [10]:
import org.apache.spark.sql.DataFrameStatFunctions
rfmCasted.describe().show()
+-------+-----------------+-----------------+------------------+------------------+
|summary|    household_key|          recency|         frequency|          monetary|
+-------+-----------------+-----------------+------------------+------------------+
|  count|             2500|             2500|              2500|              2500|
|   mean|           1250.5|          685.426|          110.5936|         2691.3844|
| stddev|721.8321596234591|62.79065528051307|115.66936759609285|2854.4925003948715|
|    min|                1|             54.0|               1.0|               6.0|
|    max|             2500|            711.0|            1300.0|           35592.0|
+-------+-----------------+-----------------+------------------+------------------+

In [11]:
rfmCasted.stat.approxQuantile("recency", Array(0,0.33,0.66,1), 0.01)
Out[11]:
Array(54.0, 697.0, 708.0, 711.0)
In [12]:
rfmCasted.stat.approxQuantile("frequency", Array(0,0.33,0.66,1), 0.01)
Out[12]:
Array(1.0, 53.0, 117.0, 1300.0)
In [13]:
rfmCasted.stat.approxQuantile("monetary", Array(0,0.33,0.66,1), 0.01)
Out[13]:
Array(6.0, 1222.0, 2975.0, 35592.0)
In [14]:
import org.apache.spark.ml.feature.QuantileDiscretizer
var discretizer = new QuantileDiscretizer().setInputCol("frequency").setOutputCol("f_score").setNumBuckets(3)
val fScore = discretizer.fit(rfmCasted).transform(rfmCasted)
discretizer = new QuantileDiscretizer().setInputCol("recency").setOutputCol("r_score").setNumBuckets(3)
val rScore = discretizer.fit(fScore).transform(fScore)
discretizer = new QuantileDiscretizer().setInputCol("monetary").setOutputCol("m_score").setNumBuckets(3)
val finalScores = discretizer.fit(rScore).transform(rScore)
finalScores.sort($"r_score".desc,$"f_score".desc,$"m_score".desc).show()
+-------------+-------+---------+--------+-------+-------+-------+
|household_key|recency|frequency|monetary|f_score|r_score|m_score|
+-------------+-------+---------+--------+-------+-------+-------+
|         2261|  711.0|    429.0| 11391.0|    2.0|    2.0|    2.0|
|          900|  711.0|   1223.0| 14320.0|    2.0|    2.0|    2.0|
|          800|  711.0|    443.0|  8151.0|    2.0|    2.0|    2.0|
|         1901|  711.0|    852.0|  9347.0|    2.0|    2.0|    2.0|
|         1228|  711.0|    797.0| 12415.0|    2.0|    2.0|    2.0|
|         1510|  711.0|   1300.0|  8715.0|    2.0|    2.0|    2.0|
|         1598|  711.0|    445.0|  9677.0|    2.0|    2.0|    2.0|
|          463|  711.0|    587.0|  5066.0|    2.0|    2.0|    2.0|
|          957|  711.0|    576.0|  3008.0|    2.0|    2.0|    2.0|
|         1419|  711.0|    524.0|  6233.0|    2.0|    2.0|    2.0|
|         1379|  711.0|    509.0| 11690.0|    2.0|    2.0|    2.0|
|          909|  711.0|    713.0| 10592.0|    2.0|    2.0|    2.0|
|          762|  711.0|    886.0|  7555.0|    2.0|    2.0|    2.0|
|          956|  711.0|    621.0|  8832.0|    2.0|    2.0|    2.0|
|          707|  711.0|    498.0| 16740.0|    2.0|    2.0|    2.0|
|          936|  711.0|    502.0|  6010.0|    2.0|    2.0|    2.0|
|          631|  711.0|    483.0|  7720.0|    2.0|    2.0|    2.0|
|          334|  711.0|    466.0|  3932.0|    2.0|    2.0|    2.0|
|          771|  711.0|    497.0|  5989.0|    2.0|    2.0|    2.0|
|         1098|  711.0|    449.0|  7791.0|    2.0|    2.0|    2.0|
+-------------+-------+---------+--------+-------+-------+-------+
only showing top 20 rows

In [15]:
finalScores.cache()
Out[15]:
[household_key: int, recency: double ... 5 more fields]
In [16]:
val topCustomers = finalScores.filter("f_score == 2.0").filter("r_score == 2.0").filter("m_score == 2.0")
In [17]:
topCustomers.count()
Out[17]:
417