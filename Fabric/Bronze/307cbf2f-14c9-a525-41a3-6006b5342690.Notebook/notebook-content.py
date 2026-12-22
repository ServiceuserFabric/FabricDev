# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b1df83e8-4963-4129-b9a8-db8ced7800dd",
# META       "default_lakehouse_name": "Bronze_lakehouse",
# META       "default_lakehouse_workspace_id": "6b06974a-4346-4a38-bc5a-d42e564a6bec"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Import libaries

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/API_Data_cust_prod_All/2026-11-11/data_page_2.json")
# df now is a Spark DataFrame containing JSON data from "Files/API_Data_cust_prod_All/2026-11-11/data_page_2.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import datetime
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col, explode_outer
from pyspark.sql.types import (StructType, StructField, ArrayType, StringType,
                               LongType, DoubleType, BooleanType)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Function for flattern JSON files

# CELL ********************

def flatten_df(df: DataFrame) -> DataFrame:
    # Funktion til at flade skemaet ud ved at traversere alle strukturerede felter
    def flatten_schema(schema, prefix=''):
        fields = []
        for field in schema.fields:
            name = prefix + field.name
            dtype = field.dataType
            # Hvis feltet er en StructType, kaldes funktionen rekursivt for at flade den ud
            if isinstance(dtype, StructType):
                fields += flatten_schema(dtype, prefix=name + '.')
            else:
                fields.append(name)
        return fields

    # Funktion til at vælge og aliasere kolonnerne, så punktum erstattes med understregning
    def select_columns(df, columns):
        return df.select([col(column).alias(column.replace('.', '_')) for column in columns])

    # Funktion til at eksplodere alle ArrayType felter i DataFrame
    def explode_columns(df, schema):
        for field in schema.fields:
            if isinstance(field.dataType, ArrayType):
                df = df.withColumn(field.name, explode_outer(col(field.name)))
        return df

    while True:
        # Flad skemaet ud
        schema = df.schema
        columns = flatten_schema(schema)
        df = select_columns(df, columns)
        
        # Tjek det nye skema og eksploder eventuelle ArrayType felter
        new_schema = df.schema
        if all(not isinstance(field.dataType, ArrayType) for field in new_schema.fields):
            break
        df = explode_columns(df, new_schema)
    
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Cust Prod import data to lakehouse

# CELL ********************

# Læs JSON-filerne ind i en DataFrame
# Få den aktuelle dato
current_date = datetime.datetime.now().strftime("%Y-%m-%d")

# Generer stien dynamisk
path = f"Files/API_Data_cust_prod_All/{current_date}/data_page_*.json"


# Læs JSON-filerne ind i en DataFrame
df = spark.read.json(path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fast skema, så tabellen ikke ændrer sig, hvis et felt er null i hele udtrækket
discount_t = StructType([StructField(n, t) for n, t in [
    ("id", StringType()), ("discountTemplateId", LongType()), ("level", StringType()),
    ("value", StringType()), ("rule", StringType()), ("fromStamp", StringType()),
    ("fromStampISO", StringType()), ("toStamp", StringType()), ("toStampISO", StringType()),
    ("duration", StringType()), ("durationUnit", StringType()), ("description", StringType()),
    ("note", StringType()), ("isValid", BooleanType()), ("salesUserId", LongType())]])
sub_t = ArrayType(StructType([StructField(n, t) for n, t in [
    ("id", StringType()), ("price", DoubleType()), ("name", StringType()),
    ("discount", discount_t), ("vat", DoubleType()), ("productNumber", StringType()),
    ("financeAccount", StringType()), ("from", StringType()), ("fromISO", StringType()),
    ("to", StringType()), ("toISO", StringType())]]))

has_subs = ("productConf" in df.columns
            and isinstance(df.schema["productConf"].dataType, StructType)
            and "subscriptions" in df.schema["productConf"].dataType.fieldNames())

if has_subs:
    subs = (df
        .select(F.col("id").alias("customerProductId"), "customerKey",
                F.from_json(F.to_json("productConf.subscriptions"), sub_t).alias("s"))
        .select("customerProductId", "customerKey",
                F.posexplode("s").alias("subscriptionSeq", "sub"))
        .dropDuplicates(["customerProductId", "subscriptionSeq"])
        .select("customerProductId", "customerKey", "subscriptionSeq",
                F.col("sub.id").alias("subscriptionId"), "sub.name", "sub.price", "sub.vat",
                "sub.productNumber", "sub.financeAccount",
                F.col("sub.from").alias("fromStamp"), F.to_timestamp("sub.fromISO").alias("fromISO"),
                F.col("sub.to").alias("toStamp"),     F.to_timestamp("sub.toISO").alias("toISO"),
                *[F.col(f"sub.discount.{c}").alias(f"discount_{c}") for c in discount_t.fieldNames()]))

    (subs.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable("all_data_cust_prod_subscriptions"))
    print(f"Subscriptions written: {spark.table('all_data_cust_prod_subscriptions').count()}")
else:
    print("No productConf.subscriptions in this extract - subscriptions table not updated")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Brug funktionen til at udfolde DataFrame
df_expanded = flatten_df(df)

print(f"Rows before deduplication:{df_expanded.count()}")

# Fjern dubletter baseret på kolonnen "id"
df_expanded = df_expanded.dropDuplicates(['id'])

print(f"Rows after deduplication:{df_expanded.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Overskriv tabellen med den udfoldede DataFrame
df_expanded.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("all_data_cust_prod")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Customer table import data to lakehouse

# CELL ********************

# Læs JSON-filerne ind i en DataFrame
# Få den aktuelle dato
current_date = datetime.datetime.now().strftime("%Y-%m-%d")

# Generer stien dynamisk
path = f"Files/API_Data_customer_table_All/{current_date}/data_page_*.json"
# path = f"Files/API_Data_customer_table_All/2025-10-09/data_page_*.json"

# Læs JSON-filerne ind i en DataFrame
df = spark.read.json(path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Brug funktionen til at udfolde DataFrame
df_expanded = flatten_df(df)

print(f"Rows before deduplication:{df_expanded.count()}")

# Fjern dubletter baseret på kolonnen "id"
# df_expanded = df_expanded.dropDuplicates(['id'])
df_expanded = df_expanded.dropDuplicates(['id', 'accounts_id'])

print(f"Rows after deduplication:{df_expanded.count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Overskriv tabellen med den udfoldede DataFrame
df_expanded.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("All_data_customer_table")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Product config data import data to lakehouse

# CELL ********************

# Læs JSON-filerne ind i en DataFrame
# Få den aktuelle dato
current_date = datetime.datetime.now().strftime("%Y-%m-%d")

# Generer stien dynamisk
path = f"Files/API_Data_product_config_All/{current_date}/data_page_0.json"

# Læs JSON-filerne ind i en DataFrame
df = spark.read.json(path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Brug funktionen til at udfolde DataFrame
df_expanded = flatten_df(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Overskriv tabellen med den udfoldede DataFrame
df_expanded.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("All_data_product_config")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # IO data import data to lakehouse

# CELL ********************

# Læs JSON-filerne ind i en DataFrame
# Få den aktuelle dato
current_date = datetime.datetime.now().strftime("%Y-%m-%d")

# Generer stien dynamisk
path = f"Files/API_Data_IO_All/{current_date}/data_page_*.json"

# Læs JSON-filerne ind i en DataFrame
df = spark.read.json(path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Brug funktionen til at udfolde DataFrame
df_expanded = flatten_df(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Overskriv tabellen med den udfoldede DataFrame
df_expanded.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("All_data_IO")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Customer group import data to lakehouse

# CELL ********************

# Læs JSON-filerne ind i en DataFrame
# Få den aktuelle dato
current_date = datetime.datetime.now().strftime("%Y-%m-%d")

# Generer stien dynamisk
path = f"Files/API_Data_Customer_Groups_All/{current_date}/data_page_*.json"

# Læs JSON-filerne ind i en DataFrame
df = spark.read.json(path)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Brug funktionen til at udfolde DataFrame
df_expanded = flatten_df(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Overskriv tabellen med den udfoldede DataFrame
df_expanded.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("All_data_Customer_Groups")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Functions for full load of accounts, discount templates, framework agreements and users

# CELL ********************

def flatten_keep_arrays(df: DataFrame) -> DataFrame:
    # Flader structs ud (a.b -> a_b) ligesom flatten_df, men eksploderer ikke arrays.
    # Arrays gemmes som JSON-tekst, så der altid er præcis én række pr. id, og ingen elementer går tabt.
    def walk(schema, parents=()):
        for field in schema.fields:
            path = parents + (field.name,)
            if isinstance(field.dataType, StructType):
                yield from walk(field.dataType, path)
                continue
            column = F.col(".".join(f"`{p}`" for p in path))
            is_key = field.name == "id" or field.name.endswith(("Id", "Key"))
            if isinstance(field.dataType, ArrayType):
                column = F.to_json(column)
            elif isinstance(field.dataType, LongType) and not is_key:
                # Et beløb kan være 10 i dag og 12.5 i morgen - undgå at tabellen låses til heltal
                column = column.cast("double")
            yield column.alias("_".join(path))

    return df.select(list(walk(df.schema)))


def overwrite_table(df: DataFrame, table: str) -> None:
    # Full load: tabellen overskrives. Et tomt udtræk sletter ikke de eksisterende data.
    if df.isEmpty():
        print(f"{table}: ingen data i udtrækket - tabellen er ikke opdateret")
        return

    source = flatten_keep_arrays(df).where("id IS NOT NULL").dropDuplicates(["id"])
    source.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    print(f"{table}: {df.count()} rækker læst, {spark.table(table).count()} rækker skrevet")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Accounts import data to lakehouse

# CELL ********************

current_date = datetime.datetime.now().strftime("%Y-%m-%d")
df = spark.read.json(f"Files/API_Data_Accounts_All/{current_date}/data_page_*.json")
overwrite_table(df, "Bronze_lakehouse.all_data_accounts")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Discount templates import data to lakehouse

# CELL ********************

current_date = datetime.datetime.now().strftime("%Y-%m-%d")
df = spark.read.json(f"Files/API_Data_discount_templates_All/{current_date}/data_page_*.json")
overwrite_table(df, "Bronze_lakehouse.all_data_discount_templates")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Framework agreements import data to lakehouse

# CELL ********************

current_date = datetime.datetime.now().strftime("%Y-%m-%d")
df = spark.read.json(f"Files/API_Data_framework_agreements_All/{current_date}/data_page_*.json")
overwrite_table(df, "Bronze_lakehouse.all_data_framework_agreements")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Users import data to lakehouse

# CELL ********************

current_date = datetime.datetime.now().strftime("%Y-%m-%d")
df = spark.read.json(f"Files/API_Data_users_All/{current_date}/data_page_*.json")
overwrite_table(df, "Bronze_lakehouse.all_data_users")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
