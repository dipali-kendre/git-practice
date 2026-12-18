# Databricks notebook source
df=spark.read.table('samples.bakehouse.sales_franchises')

# COMMAND ----------

df.printSchema()
df.show()
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1797399616741.png](./image_1797399616741.png "image_1797399616741.png")
# MAGIC ### - > 

# COMMAND ----------

# DBTITLE 1,csv_with_header
df=spark.read\
.option("header","true")\
.option("InferSchema","true")\
.csv("/Volumes/test/test_schema/src_files/sales.csv")
display(df)

# COMMAND ----------

# DBTITLE 1,csv_without_header
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,DoubleType
schema=StructType([
  StructField("id",IntegerType(),True),
  StructField("customer_name",StringType(),True),
  StructField("product",StringType(),True),
  StructField("quantity",IntegerType(),True),
  StructField("price",DoubleType(),True),
  StructField("remarks",StringType(),True)
])
df=spark.read\
.schema(schema)\
.csv("/Volumes/test/test_schema/src_files/sales_no_header.csv")
display(df)


# COMMAND ----------

# DBTITLE 1,delimeter |
df=spark.read\
.option("header","true")\
.option("InferSchema","true")\
.option("delimiter","|")\
.option("quote","'")\
.option("escape","#")\
.option("multiline","true")\
.csv("/Volumes/test/test_schema/src_files/sales_pipe_single_quote_escape_multiline.csv")
display(df)

# COMMAND ----------

df.write.format("json").save("/Volumes/test/test_schema/src_files/csv_to_json_sales_pipe_single_quote_escape_multiline.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1797402752789.png](./image_1797402752789.png "image_1797402752789.png")
# MAGIC
# MAGIC ![image_1797402913043.png](./image_1797402913043.png "image_1797402913043.png")
# MAGIC
# MAGIC ![image_1797403121541.png](./image_1797403121541.png "image_1797403121541.png")
# MAGIC
# MAGIC ![image_1797403303238.png](./image_1797403303238.png "image_1797403303238.png")

# COMMAND ----------

# DBTITLE 1,save as parquet
df.write.format("parquet").save("/Volumes/test/test_schema/src_files/csv_to_parquet_sales_pipe_single_quote_escape_multiline.parquet")

# COMMAND ----------

# DBTITLE 1,read from parquet
df2=spark.read.format("parquet").load("/Volumes/test/test_schema/src_files/csv_to_parquet_sales_pipe_single_quote_escape_multiline.parquet")
display(df2)

# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1797407335690.png](./image_1797407335690.png "image_1797407335690.png")
# MAGIC
# MAGIC

# COMMAND ----------

df1=spark.read.format("json").load("/Volumes/test/test_schema/src_files/sales_corrupted.json")
df2=spark.read\
    .option("mode","Failfast")\
    .format("json")\
    .load("/Volumes/test/test_schema/src_files/sales_corrupted.json")
df3=spark.read\
    .option("mode","DropMalformed")\
    .format("json")\
    .load("/Volumes/test/test_schema/src_files/sales_corrupted.json")  
df4=spark.read\
    .option("badrecordsPath","/Volumes/test/test_schema/src_files/bad_records")\
    .format("json")\
    .load("/Volumes/test/test_schema/src_files/sales_corrupted.json")
df5=spark.read\
    .option("recurseFileLookup","True")\
    .format("json")\
    .load("/Volumes/test/test_schema/src_files/bad_records/20261216T080838/bad_records/"          )          
display(df1)
display(df3)
display(df4)
display(df5)
display(df2)


# COMMAND ----------

# DBTITLE 1,reading unstructured data files(log files)

df1=spark.read.option("encoding","UTF-8").format("binaryFile").load("/Volumes/test/test_schema/src_files/log_files/")
df=spark.read.text("/Volumes/test/test_schema/src_files/log_files/", wholetext=True)
df2=df.selectExpr("value", "_metadata.file_path", "_metadata.file_name","_metadata.file_size","_metadata.file_modification_time")
display(df1)
display(df)
display(df2)

# COMMAND ----------

# MAGIC %md
# MAGIC DATABASE CONNECTION USING JDBC 

# COMMAND ----------

from pyspark.sql import SparkSession
jdbc_url="jdbc url from sql warehouse developer settings"
access_token="secret generated in above path"

query="(select * from samples.bakehouse.sales_franchises limit 100) as t"

df=spark.read\
    .format("jdbc")\
    .option("url",jdbc_url)\
    .option("dbtable","samples.bakehouse.sales_franchises")\
    .option("user","token")\
    .option("password",access_token)\
    .load()
display(df)   
# OR

df=spark.read\
    .format("jdbc")\
    .option("url",jdbc_url)\
    .option("query",query)\
    .option("user","token")\
    .option("password",access_token)\
    .load()
display(df)




# COMMAND ----------

# MAGIC %md
# MAGIC ![image_1797433811326.png](./image_1797433811326.png "image_1797433811326.png")

# COMMAND ----------

# DBTITLE 1,basic transformations
from pyspark.sql.functions import col
df1=spark.read.table("samples.bakehouse.sales_franchises")
#display(df1)
df2=df1
#display(df2)
df3=df1.union(df2).distinct().orderBy(col("name").desc())
display(df3)
df3.repartition(10).collect()

# COMMAND ----------

df=spark.read.table("samples.bakehouse.sales_franchises")
display(df)
df.limit(10).createOrReplaceTempView("sample_view")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sample_view

# COMMAND ----------

# DBTITLE 1,numeric-str functions
from pyspark.sql.functions import *
df=spark.read.table("samples.bakehouse.sales_transactions").limit(20)
#display(df)
df2=df.withColumn("myCol",round(pow("unitPrice",2)/6,2))
display(df2)
df3=df.withColumn("lower_product",lower(col("product")))\
    .withColumn("upper_product",upper(col("product")))\
    .withColumn("trim_product",trim(col("product")))\
    .withColumn("substr_product",substring(col("product"),0,3))\
    .withColumn("lpad_product",lpad(col("product"),10,"0"))\
    .withColumn("rpad_product",rpad(col("product"),10,"0"))\
    .withColumn("ltrim_product",ltrim(col("product")))\
    .withColumn("rtrim_product",rtrim(col("product")))\
    .withColumn("repeat_product",repeat(col("product"),3))\
    .withColumn("concat_product",expr("concat(product,' ',franchiseID)"))\
    .withColumn("split_product",expr("split(product,' ')"))\
    .limit(5)    
display(df3)


# COMMAND ----------

# DBTITLE 1,regex
from pyspark.sql.functions import *
df=spark.read.table("samples.bakehouse.sales_transactions").limit(10)
#display(df)
df2=df.select("product")\
    .withColumn("product_extract",regexp_extract("product",r'^\S+\s+(\S+)\s+\S+\$',1))\
    .withColumn("product_replace",regexp_replace("product",r'^\S+\s+(\S+)\s+\S+\$','AAAA'))
display(df2)


# COMMAND ----------

# DBTITLE 1,dateTime
from pyspark.sql.functions import *
df=spark.read.table("samples.bakehouse.sales_transactions").limit(10)
#display(df)
df2=df.select("dateTime")\
    .withColumn("day",current_date())\
    .withColumn("now",current_timestamp())\
    .withColumn("hour",date_format(col("dateTime"),"HH"))\
    .withColumn("date_add",date_add(to_date(col("dateTime")),5))\
    .withColumn("months_add",add_months(to_date(col("dateTime")),5))\
    .withColumn("day_sub",date_sub(to_date(col("dateTime")),5))\
    .withColumn("months_sub",add_months(to_date(col("dateTime")),-5))\
    .withColumn("custome_date",to_date(lit("12122026"),"ddMMyyyy"))\
    .withColumn("custome_timestamp",to_timestamp(lit("12122026142315"),"MMddyyyyHHmmss"))   
display(df2)  
   

# COMMAND ----------

# DBTITLE 1,coalesce and case
from pyspark.sql.functions import *
df=spark.read.table("samples.bakehouse.sales_transactions")
#display(df)
df2=df.select("customerID","transactionID")\
    .withColumn("coalesce_cust_id",expr("coalesce(customerID,transactionID)"))\
    .withColumn("case_customer_id",expr("CASE WHEN customerID IS NULL THEN transactionID ELSE customerID END"))\
    .na.drop(subset=["transactionID"]) 
    #.na.drop("all")\
    #.na.fill("m")       
    #.filter("customerID IS NULL")       
display(df2)    