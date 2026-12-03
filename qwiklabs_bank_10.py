# part_10_atm_and_summaries.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, BooleanType, DateType, DecimalType, StringType


# --- Helper Functions ---
def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def main():
  spark = (
      SparkSession.builder.appName("Part10_ATMAndSummaries")
      .getOrCreate()
  )

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 10 (Final): ATM Data, Product Details, Segmentation,"
      " Summary ---"
  )

  # Table 91: ATM Status Reference
  df = spark.createDataFrame(
      [
          ("ACTIVE", "Operational", True),
          ("MAINTENANCE", "Down for maintenance", False),
          ("OUT_OF_SERVICE", "Out of service", False),
      ],
      ["status_code", "status_description", "is_operational"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.ATM_Status_Reference",
  )

  # Table 92: Raw ATM Transaction Data
  df = spark.createDataFrame(
      [(
          "ATMTXN001",
          "ATM-Switch",
          "ATM-SN-12345",
          "CARD001",
          "ACC001",
          "WDL",
          "2025-07-17 14:30:00",
          "200.00",
          "200.00",
          "300",
          "PLN",
          "00",
          "AUTH123",
      )],
      [
          "raw_atm_txn_id",
          "source_system",
          "raw_atm_identifier",
          "raw_card_id",
          "raw_account_id",
          "txn_type_raw",
          "txn_timestamp_text",
          "requested_amount_text",
          "dispensed_amount_text",
          "deposit_amount_text",
          "currency_raw",
          "response_code_raw",
          "auth_code_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.ATM_Transaction_Raw",
  )

  # Table 93: Parsed ATM Transaction Data
  df_parsed = (
      read_table(spark, "qwiklabs_bank.ATM_Transaction_Raw")
      .select(
          "raw_atm_txn_id",
          "source_system",
          F.trim("raw_atm_identifier").alias("raw_atm_identifier"),
          F.trim("raw_card_id").alias("raw_card_id"),
          F.trim("raw_account_id").alias("raw_account_id"),
          F.trim("txn_type_raw").alias("atm_txn_type_code"),
          F.to_timestamp("txn_timestamp_text").alias("transaction_timestamp"),
          F.col("requested_amount_text")
          .cast(DecimalType(18, 2))
          .alias("requested_amount"),
          F.col("dispensed_amount_text")
          .cast(DecimalType(18, 2))
          .alias("dispensed_amount"),
          F.col("deposit_amount_text")
          .cast(DecimalType(18, 2))
          .alias("deposit_amount"),
          F.upper(F.trim("currency_raw")).alias("currency_code"),
          F.trim("response_code_raw").alias("response_code"),
          F.trim("auth_code_raw").alias("authorization_code"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed, "qwiklabs_bank.ATM_Transaction_Parsed")

  # Table 94: ATM Transaction Type Reference
  df = spark.createDataFrame(
      [
          ("WDL", "Withdrawal", "Debit"),
          ("DEP", "Deposit", "Credit"),
          ("BAL", "Balance Inquiry", "None"),
      ],
      ["atm_txn_type_code", "description", "financial_impact"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.ATM_Transaction_Type_Reference",
  )

  # Table 95: ATM Response Code Reference
  df = spark.createDataFrame(
      [
          ("00", "Approved", True, False, "Approval"),
          ("51", "Insufficient funds", False, True, "Denial"),
      ],
      ["response_code", "description", "is_success", "is_denial", "category"],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.ATM_Response_Code_Reference",
  )

  # Table 96: Validated ATM Transaction Data
  # Simplified validation
  df_validated_atm = (
      read_table(spark, "qwiklabs_bank.ATM_Transaction_Parsed")
      .withColumn("validation_status", F.lit("Valid"))
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated_atm, "qwiklabs_bank.ATM_Transaction_Validated")

  # Table 97: ATM Transaction Fact Table
  df_fact_atm = (
      read_table(spark, "qwiklabs_bank.ATM_Transaction_Validated")
      .filter(F.col("validation_status") == "Valid")
      .select(
          uuid_udf().alias("atm_transaction_fact_id"),
          F.col("raw_atm_txn_id").alias("source_atm_txn_id"),
          "source_system",
          F.lit(None).cast(StringType()).alias("atm_master_id"),
          F.lit(None).cast(StringType()).alias("card_master_id"),
          F.lit(None).cast(StringType()).alias("account_master_id"),
          "atm_txn_type_code",
          "transaction_timestamp",
          F.from_utc_timestamp("transaction_timestamp", "CET").alias(
              "transaction_datetime_warsaw"
          ),
          "currency_code",
          F.col("dispensed_amount").alias("primary_transaction_amount"),
          F.lit("Debit").alias("atm_txn_financial_impact"),
          "requested_amount",
          "dispensed_amount",
          "deposit_amount",
          "response_code",
          F.lit(True).alias("is_success"),
          F.lit(False).alias("is_denial"),
          "authorization_code",
          "validation_timestamp",
      )
  )
  save_table(df_fact_atm, "qwiklabs_bank.ATM_Transaction_Fact")

  # Table 98: Product Detail Reference
  df = spark.createDataFrame(
      [(
          "CHK_PREM",
          "Premium Checking",
          "Deposit Account",
          "Checking",
          "High-yield checking with perks",
          "ACTIVE",
          "2020-01-01",
          "2021-01-01",
          "Tiered",
          10000.00,
          12,
          100,
          100000,
          ["No ATM fees", "Higher interest"],
          "",
          ["HNW"],
      )],
      [
          "product_code",
          "product_name",
          "product_category",
          "product_sub_category",
          "product_description",
          "status",
          "launch_date",
          "discontinued_date",
          "interest_rate_type",
          "minimum_balance_required",
          "term_months",
          "credit_limit_min",
          "credit_limit_max",
          "features",
          "fees_schedule_url",
          "target_segment_codes",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Product_Detail_Reference",
  )

  # Table 99: Customer Segment Assignment
  # This table is typically populated by a separate segmentation modeling job. We create it empty.
  schema = (
      "segment_assignment_id STRING, customer_master_id STRING, segment_code"
      " STRING, assignment_date DATE, valid_from_date DATE, valid_to_date DATE,"
      " assignment_method STRING, score_or_reason STRING, is_current BOOLEAN,"
      " load_timestamp TIMESTAMP"
  )
  save_table(
      spark.createDataFrame([], schema),
      "qwiklabs_bank.Customer_Segment_Assignment",
  )
  # Example population logic (commented out):
  # df_pop = read_table(spark, "qwiklabs_bank.Customer_Profile_Snapshot").withColumn("segment_code", F.when(F.col("total_balance_usd_equivalent") > 100000, "MASS_AFFLUENT").otherwise("STANDARD"))
  # ... complex MERGE logic would follow to handle SCD2 ...

  # Table 100: Customer Interaction Summary
  df_mkt_int = read_table(spark, "qwiklabs_bank.Marketing_Interaction")
  df_web_sess = read_table(spark, "qwiklabs_bank.Web_Session_Validated")
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master")

  df_mkt_summary = df_mkt_int.groupBy("customer_master_id").agg(
      F.max("response_timestamp").alias("last_marketing_response_timestamp"),
      F.count("*").alias("total_marketing_responses"),
  )
  df_web_summary = (
      df_web_sess.filter(F.col("customer_master_id").isNotNull())
      .groupBy("customer_master_id")
      .agg(
          F.max("session_start_timestamp").alias("last_web_session_timestamp"),
          F.countDistinct("raw_session_id").alias("total_web_sessions"),
      )
  )

  df_summary = (
      df_cust_master.alias("cm")
      .join(df_mkt_summary.alias("ms"), "customer_master_id", "left")
      .join(df_web_summary.alias("ws"), "customer_master_id", "left")
      .select(
          "cm.customer_master_id",
          "cm.full_name",
          "ms.last_marketing_response_timestamp",
          F.coalesce(F.col("ms.total_marketing_responses"), F.lit(0)).alias(
              "total_marketing_responses"
          ),
          "ws.last_web_session_timestamp",
          F.coalesce(F.col("ws.total_web_sessions"), F.lit(0)).alias(
              "total_web_sessions"
          ),
      )
      .withColumn(
          "last_known_interaction_timestamp",
          F.greatest(
              F.col("last_marketing_response_timestamp"),
              F.col("last_web_session_timestamp"),
          ),
      )
      .withColumn("snapshot_date", F.current_date())
  )
  save_table(df_summary, "qwiklabs_bank.Customer_Interaction_Summary")

  print("\n--- Pipeline Finished Successfully! ---")
  spark.stop()


if __name__ == "__main__":
  main()