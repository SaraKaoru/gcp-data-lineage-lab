import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType


def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())


def main():
  spark = (
      SparkSession.builder.appName("Part02_ValidationAndMastering")
      .getOrCreate()
  )

  print("--- Part 2: Validation and Core Entity Creation ---")

  # Table 12: Address_Data_Validated
  df_addr_parsed = read_table(spark, "qwiklabs_bank.Address_Data_Parsed")
  df_country_ref = read_table(spark, "qwiklabs_bank.Country_Reference")
  df_addr_type_ref = read_table(spark, "qwiklabs_bank.Address_Type_Reference")
  df_validated = (
      df_addr_parsed.alias("p")
      .join(
          F.broadcast(df_country_ref).alias("c_ref"),
          F.col("p.country_code_alpha2") == F.col("c_ref.country_code_alpha2"),
          "left",
      )
      .join(
          F.broadcast(df_addr_type_ref).alias("at_ref"),
          F.col("p.address_type_id") == F.col("at_ref.address_type_id"),
          "left",
      )
      .select(
          "p.raw_address_id",
          "p.source_system",
          "p.raw_customer_id",
          "p.address_type_id",
          "at_ref.address_type_description",
          "p.street_address_line1",
          "p.street_address_line2",
          "p.city_name",
          "p.state_or_province_name",
          "p.postal_code_text",
          "p.country_code_alpha2",
          "c_ref.country_name",
          "p.is_primary_address",
          "p.valid_from_date",
          "p.valid_to_date",
          "p.raw_ingestion_timestamp",
          "p.parsing_timestamp",
          F.when(
              F.col("c_ref.country_code_alpha2").isNull(),
              "Invalid Country Code",
          )
          .when(
              F.col("at_ref.address_type_id").isNull(), "Invalid Address Type"
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Address_Data_Validated")

  # Table 13: Address_Master
  df_addr_validated = read_table(spark, "qwiklabs_bank.Address_Data_Validated")
  df_to_insert = (
      df_addr_validated.filter(F.col("validation_status") == "Valid")
      .groupBy(
          "street_address_line1",
          "street_address_line2",
          "city_name",
          "state_or_province_name",
          "postal_code_text",
          "country_code_alpha2",
      )
      .agg(
          F.min("validation_timestamp").alias("first_seen_timestamp"),
          F.max("validation_timestamp").alias("last_seen_timestamp"),
      )
      .withColumn("address_master_id", uuid_udf())
  )
  save_table(df_to_insert, "qwiklabs_bank.Address_Master")

  # Table 14: Customer_Data_Validated
  df_cust_parsed = read_table(spark, "qwiklabs_bank.Customer_Data_Parsed")
  df_cust_status_ref = read_table(spark, "qwiklabs_bank.Customer_Status_Reference")
  df_validated = (
      df_cust_parsed.alias("p")
      .join(
          F.broadcast(df_country_ref).alias("c_ref"),
          F.col("p.country_code_alpha2") == F.col("c_ref.country_code_alpha2"),
          "left",
      )
      .join(
          F.broadcast(df_cust_status_ref).alias("cs_ref"),
          F.col("p.status_code") == F.col("cs_ref.status_code"),
          "left",
      )
      .select(
          "p.*",
          "c_ref.country_name",
          "cs_ref.status_description",
          F.when(
              F.col("c_ref.country_code_alpha2").isNull(),
              "Invalid Country Code",
          )
          .when(F.col("cs_ref.status_code").isNull(), "Invalid Status Code")
          .when(
              F.col("p.date_of_birth").isNull(), "Invalid Date of Birth Format"
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Customer_Data_Validated")

  # Table 15: Customer_Master
  df_cust_validated = read_table(spark, "qwiklabs_bank.Customer_Data_Validated")
  df_to_insert = (
      df_cust_validated.filter(F.col("validation_status") == "Valid")
      .groupBy(
          "raw_customer_id",
          "source_system",
          "first_name",
          "last_name",
          "date_of_birth",
          "status_code",
      )
      .agg(
          F.min("validation_timestamp").alias("created_timestamp"),
          F.max("validation_timestamp").alias("last_updated_timestamp"),
      )
      .withColumn("customer_master_id", uuid_udf())
      .withColumn(
          "full_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name"))
      )
      .withColumn("gender", F.lit(None).cast(StringType()))
      .withColumn("primary_email", F.col("first_name").alias("email_address"))
      .withColumn("primary_phone", F.lit(None).cast(StringType()))
      .select(
          "customer_master_id",
          F.col("raw_customer_id").alias("primary_raw_customer_id"),
          F.col("source_system").alias("source_system_origin"),
          "first_name",
          "last_name",
          "full_name",
          "date_of_birth",
          "gender",
          "primary_email",
          "primary_phone",
          "status_code",
          "created_timestamp",
          "last_updated_timestamp",
      )
  )
  save_table(df_to_insert, "qwiklabs_bank.Customer_Master")

  # Table 16: Customer_Address_Link
  df_addr_validated = read_table(spark, "qwiklabs_bank.Address_Data_Validated").alias(
      "av"
  )
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm")
  df_addr_master = read_table(spark, "qwiklabs_bank.Address_Master").alias("am")
  join_cond = (
      (F.col("av.street_address_line1") == F.col("am.street_address_line1"))
      & (F.col("av.city_name") == F.col("am.city_name"))
      & (
          F.col("av.state_or_province_name")
          == F.col("am.state_or_province_name")
      )
      & (
          (
              F.col("av.street_address_line2").isNull()
              & F.col("am.street_address_line2").isNull()
          )
          | (
              F.col("av.street_address_line2")
              == F.col("am.street_address_line2")
          )
      )
  )
  df_link = (
      df_addr_validated.filter(F.col("av.validation_status") == "Valid")
      .join(
          df_cust_master,
          F.col("av.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
      )
      .join(df_addr_master, join_cond)
      .select(
          F.col("cm.customer_master_id"),
          F.col("am.address_master_id"),
          F.col("av.address_type_id"),
          F.col("av.is_primary_address").alias("is_primary"),
          F.col("av.valid_from_date"),
          F.col("av.valid_to_date"),
      )
      .withColumn("link_established_timestamp", F.current_timestamp())
  )
  save_table(df_link, "qwiklabs_bank.Customer_Address_Link")

  # Table 17: Branch_Address_Link
  save_table(
      spark.createDataFrame(
          [],
          "branch_id STRING, address_master_id STRING,"
          " link_established_timestamp TIMESTAMP",
      ),
      "qwiklabs_bank.Branch_Address_Link",
  )

  # Table 18: Account_Data_Raw
  df = spark.createDataFrame(
      [
          (
              "ACC001",
              "Core",
              "CUST001",
              "CHK",
              "2020-01-15",
              None,
              "1000.00",
              "5250.50",
              "USD",
              "Open",
              "500.00",
          ),
          (
              "ACC002",
              "Core",
              "CUST002",
              "SAV",
              "2021-02-20",
              "2024-02-20",
              "5000.00",
              "15300.75",
              "USD",
              "Open",
              "0.00",
          ),
          (
              "ACC003",
              "Core",
              "CUST001,CUST002",
              "SAV",
              "2022-03-10",
              None,
              "10000.00",
              "12500.00",
              "USD",
              "Open",
              "0.00",
          ),
      ],
      [
          "raw_account_id",
          "source_system",
          "raw_customer_ids",
          "account_type_code_raw",
          "open_date_text",
          "close_date_text",
          "initial_balance_text",
          "current_balance_text",
          "currency_code_raw",
          "status_raw",
          "overdraft_limit_text",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Account_Data_Raw",
  )

  # Table 19: Account_Data_Parsed
  df_raw = read_table(spark, "qwiklabs_bank.Account_Data_Raw")
  df_parsed = df_raw.select(
      F.col("raw_account_id"),
      F.col("source_system"),
      F.split(F.col("raw_customer_ids"), ",").alias("raw_customer_id_array"),
      F.upper(F.col("account_type_code_raw")).alias("account_type_code"),
      F.to_date(F.col("open_date_text")).alias("open_date"),
      F.to_date(F.col("close_date_text")).alias("close_date"),
      F.col("initial_balance_text")
      .cast("decimal(18,2)")
      .alias("initial_balance"),
      F.col("current_balance_text")
      .cast("decimal(18,2)")
      .alias("current_balance"),
      F.upper(F.col("currency_code_raw")).alias("currency_code"),
      F.col("status_raw").alias("account_status_text"),
      F.col("overdraft_limit_text")
      .cast("decimal(18,2)")
      .alias("overdraft_limit"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Account_Data_Parsed")

  # Table 20: Account_Data_Validated
  df_acct_parsed = read_table(spark, "qwiklabs_bank.Account_Data_Parsed")
  df_acct_type_ref = read_table(spark, "qwiklabs_bank.Account_Type_Reference")
  df_currency_ref = read_table(spark, "qwiklabs_bank.Currency_Reference")
  df_validated = (
      df_acct_parsed.alias("p")
      .join(
          F.broadcast(df_acct_type_ref).alias("at_ref"),
          "account_type_code",
          "left",
      )
      .join(
          F.broadcast(df_currency_ref).alias("cur_ref"), "currency_code", "left"
      )
      .select(
          "p.*",
          "at_ref.account_type_name",
          "at_ref.product_category",
          "cur_ref.currency_name",
          F.when(
              F.col("at_ref.account_type_code").isNull(),
              "Invalid Account Type Code",
          )
          .when(
              F.col("cur_ref.currency_code").isNull(), "Invalid Currency Code"
          )
          .when(F.col("p.open_date").isNull(), "Invalid Open Date Format")
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Account_Data_Validated")

  spark.stop()


if __name__ == "__main__":
  main()