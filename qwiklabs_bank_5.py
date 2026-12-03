# part_05_loan_card_pipelines.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DateType, DecimalType, LongType, StringType
from pyspark.sql.window import Window


# --- Helper Functions ---
def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def get_latest_from_group(df, partition_keys, order_key, is_asc=False):
  """Uses a window function to get the most recent record from each group."""
  order_col = F.col(order_key).asc() if is_asc else F.col(order_key).desc()
  window = Window.partitionBy(*partition_keys).orderBy(order_col)
  return (
      df.withColumn("row_num", F.row_number().over(window))
      .filter(F.col("row_num") == 1)
      .drop("row_num")
  )


def main():
  spark = (
      SparkSession.builder.appName("Part05_LoanCardPipelines")
      .getOrCreate()
  )

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 5: Loan Application & Master, Loan Account Data, Card Data"
      " Start ---"
  )

  # Table 41: Validated Loan Application Data
  df_parsed = read_table(spark, "qwiklabs_bank.Loan_Application_Parsed").alias(
      "p"
  )
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master").alias(
      "cm"
  )
  df_emp_master = read_table(spark, "qwiklabs_bank.Employee_Master").alias(
      "emp_m"
  )
  df_loan_type_ref = read_table(
      spark, "qwiklabs_bank.Loan_Type_Reference"
  ).alias("lt_ref")
  df_loan_status_ref = read_table(
      spark, "qwiklabs_bank.Loan_Status_Reference"
  ).alias("ls_ref")
  df_currency_ref = read_table(spark, "qwiklabs_bank.Currency_Reference").alias(
      "cur_ref"
  )

  df_validated = (
      df_parsed.withColumn("raw_cust_id", F.explode("raw_customer_id_array"))
      .join(
          df_cust_master,
          F.col("raw_cust_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .join(
          df_emp_master,
          F.col("p.raw_employee_id_agent")
          == F.col("emp_m.primary_raw_employee_id"),
          "left",
      )
      .join(F.broadcast(df_loan_type_ref), "loan_type_code", "left")
      .join(
          F.broadcast(df_loan_status_ref),
          F.col("p.application_status_code")
          == F.col("ls_ref.loan_status_code"),
          "left",
      )
      .join(F.broadcast(df_currency_ref), "currency_code", "left")
      .select(
          "p.raw_application_id",
          "p.source_system",
          "raw_cust_id",
          "cm.customer_master_id",
          F.col("cm.full_name").alias("applicant_full_name"),
          "p.loan_type_code",
          "lt_ref.loan_type_name",
          F.col("lt_ref.is_secured").alias("is_loan_type_secured"),
          "p.requested_amount",
          "p.requested_term_months",
          "p.currency_code",
          "cur_ref.currency_name",
          "p.loan_purpose",
          "p.application_date",
          "p.application_status_code",
          F.col("ls_ref.status_description").alias(
              "application_status_description"
          ),
          F.col("ls_ref.status_category").alias("application_status_category"),
          "ls_ref.is_application_status",
          "p.application_channel",
          "p.raw_employee_id_agent",
          F.col("emp_m.employee_master_id").alias("agent_employee_master_id"),
          F.col("emp_m.full_name").alias("agent_full_name"),
          "p.raw_ingestion_timestamp",
          "p.parsing_timestamp",
          F.when(F.col("cm.customer_master_id").isNull(), "Applicant Not Found")
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Loan_Application_Validated")

  # Table 42: Master Loan Application Table
  df_validated_loan = read_table(
      spark, "qwiklabs_bank.Loan_Application_Validated"
  ).filter(F.col("validation_status") == "Valid")
  df_latest = get_latest_from_group(
      df_validated_loan, ["raw_application_id"], "validation_timestamp"
  )
  df_master = (
      df_latest.groupBy("raw_application_id", "loan_type_code")
      .agg(
          F.first("source_system").alias("source_system_origin"),
          F.first("loan_type_name").alias("loan_type_name"),
          F.first("requested_amount").alias("requested_amount"),
          F.first("requested_term_months").alias("requested_term_months"),
          F.first("currency_code").alias("currency_code"),
          F.first("loan_purpose").alias("loan_purpose"),
          F.first("application_date").alias("application_date"),
          F.first("application_status_code").alias("application_status_code"),
          F.first("application_status_description").alias(
              "application_status_description"
          ),
          F.first("application_channel").alias("application_channel"),
          F.first("agent_employee_master_id").alias("agent_employee_master_id"),
          F.min(df_validated_loan["validation_timestamp"]).alias(
              "created_timestamp"
          ),
          F.max(df_validated_loan["validation_timestamp"]).alias(
              "last_updated_timestamp"
          ),
      )
      .withColumn("loan_application_master_id", uuid_udf())
      .select(
          "loan_application_master_id",
          F.col("raw_application_id").alias("primary_raw_application_id"),
          "source_system_origin",
          "loan_type_code",
          "loan_type_name",
          "requested_amount",
          "requested_term_months",
          "currency_code",
          "loan_purpose",
          "application_date",
          "application_status_code",
          "application_status_description",
          "application_channel",
          "agent_employee_master_id",
          "created_timestamp",
          "last_updated_timestamp",
      )
  )
  save_table(df_master, "qwiklabs_bank.Loan_Application_Master")

  # Table 43: Loan Application Customer Link
  df_app_master = read_table(
      spark, "qwiklabs_bank.Loan_Application_Master"
  ).alias("lam")
  df_link = (
      df_validated_loan.join(
          df_app_master,
          F.col("lam.primary_raw_application_id")
          == F.col("raw_application_id"),
          "inner",
      )
      .select(
          F.col("lam.loan_application_master_id"),
          F.col("customer_master_id").alias("applicant_customer_master_id"),
          F.lit("APPLICANT").alias("applicant_role"),
          F.col("validation_timestamp").alias("link_established_timestamp"),
      )
      .distinct()
  )
  save_table(df_link, "qwiklabs_bank.Loan_Application_Customer_Link")

  # Table 44: Raw Loan Account Data
  df = spark.createDataFrame(
      [(
          "LACC001",
          "LoanServicing",
          "APP001",
          "ACC004",
          "CUST001",
          "500000.00",
          "2025-06-15",
          "4.5%",
          "FIXED",
          "360",
          "2055-06-15",
          "MONTHLY",
          "2025-08-01",
          "2380.55",
          "498800.00",
          "499100.00",
          "2025-07-01",
          "2380.55",
          "0",
          "ACTIVE_GOOD",
      )],
      [
          "raw_loan_account_id",
          "source_system",
          "raw_application_id",
          "raw_account_id",
          "raw_customer_ids",
          "principal_amount_text",
          "funded_date_text",
          "interest_rate_text",
          "rate_type_raw",
          "term_months_text",
          "maturity_date_text",
          "payment_frequency_raw",
          "next_payment_date_text",
          "next_payment_amount_text",
          "outstanding_principal_balance_text",
          "outstanding_total_balance_text",
          "last_payment_date_text",
          "last_payment_amount_text",
          "delinquency_days_text",
          "status_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Loan_Account_Raw",
  )

  # Table 45: Parsed Loan Account Data
  df_raw = read_table(spark, "qwiklabs_bank.Loan_Account_Raw")
  df_parsed = df_raw.select(
      "raw_loan_account_id",
      "source_system",
      "raw_application_id",
      "raw_account_id",
      F.split("raw_customer_ids", ",").alias("raw_customer_id_array"),
      F.col("principal_amount_text")
      .cast(DecimalType(18, 2))
      .alias("principal_amount"),
      F.to_date("funded_date_text").alias("funded_date"),
      (
          F.regexp_replace("interest_rate_text", "%", "").cast(
              DecimalType(10, 4)
          )
          / 100
      ).alias("interest_rate"),
      F.upper("rate_type_raw").alias("rate_type"),
      F.col("term_months_text").cast(LongType()).alias("term_months"),
      F.to_date("maturity_date_text").alias("maturity_date"),
      F.upper("payment_frequency_raw").alias("payment_frequency"),
      F.to_date("next_payment_date_text").alias("next_payment_date"),
      F.col("next_payment_amount_text")
      .cast(DecimalType(18, 2))
      .alias("next_payment_amount"),
      F.col("outstanding_principal_balance_text")
      .cast(DecimalType(18, 2))
      .alias("outstanding_principal_balance"),
      F.col("outstanding_total_balance_text")
      .cast(DecimalType(18, 2))
      .alias("outstanding_total_balance"),
      F.to_date("last_payment_date_text").alias("last_payment_date"),
      F.col("last_payment_amount_text")
      .cast(DecimalType(18, 2))
      .alias("last_payment_amount"),
      F.col("delinquency_days_text").cast(LongType()).alias("delinquency_days"),
      F.upper("status_raw").alias("loan_account_status_code"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Loan_Account_Parsed")

  # Table 46: Validated Loan Account Data
  # Simplified validation for this example
  df_validated_loan_acct = df_parsed.withColumn(
      "validation_status", F.lit("Valid")
  ).withColumn("validation_timestamp", F.current_timestamp())
  save_table(df_validated_loan_acct, "qwiklabs_bank.Loan_Account_Validated")

  # Table 47: Card Type Reference
  df = spark.createDataFrame(
      [
          ("VS_CRED_SIG", "Visa", "Credit", "Signature", True, False),
          ("MC_DEB_STD", "Mastercard", "Debit", "Standard", False, True),
      ],
      [
          "card_type_code",
          "card_network",
          "card_product_type",
          "card_product_name",
          "is_credit",
          "is_debit",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Card_Type_Reference",
  )

  # Table 48: Card Status Reference
  df = spark.createDataFrame(
      [
          ("ACTIVE", "Card is active", True, False, False),
          ("LOST", "Reported as lost", False, True, False),
          ("EXPIRED", "Card has expired", False, False, True),
      ],
      [
          "card_status_code",
          "status_description",
          "is_active_status",
          "is_blocked_status",
          "is_closed_status",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Card_Status_Reference",
  )

  # Table 49: Raw Card Data
  df = spark.createDataFrame(
      [(
          "CARD001",
          "CardSys",
          "tok_1234...5678",
          "JOHN DOE",
          "ACC001",
          "CUST001",
          "MC_DEB_STD",
          "2023-01-15",
          "01/27",
          True,
          "ACTIVE",
          "100",
          "100",
          "ADDR01",
      )],
      [
          "raw_card_id",
          "source_system",
          "card_number_token",
          "cardholder_name_raw",
          "raw_account_id",
          "raw_customer_id",
          "card_type_raw",
          "issue_date_text",
          "expiry_date_text",
          "card_verification_value_present",
          "status_raw",
          "credit_limit_text",
          "cash_limit_text",
          "billing_address_raw_id",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Card_Data_Raw",
  )

  # Table 50: Parsed Card Data
  df_raw = read_table(spark, "qwiklabs_bank.Card_Data_Raw")
  df_parsed = (
      df_raw.withColumn(
          "expiry_date",
          F.last_day(
              F.to_date(
                  F.concat(
                      F.lit("20"),
                      F.substring(F.col("expiry_date_text"), 4, 2),
                      F.lit("-"),
                      F.substring(F.col("expiry_date_text"), 1, 2),
                      F.lit("-01"),
                  )
              )
          ),
      )
      .select(
          "raw_card_id",
          "source_system",
          "card_number_token",
          "cardholder_name_raw",
          "raw_account_id",
          "raw_customer_id",
          F.upper("card_type_raw").alias("card_type_code"),
          F.to_date("issue_date_text").alias("issue_date"),
          "expiry_date",
          "card_verification_value_present",
          F.upper("status_raw").alias("card_status_code"),
          F.col("credit_limit_text")
          .cast(DecimalType(18, 2))
          .alias("credit_limit"),
          F.col("cash_limit_text").cast(DecimalType(18, 2)).alias("cash_limit"),
          "billing_address_raw_id",
          F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed, "qwiklabs_bank.Card_Data_Parsed")

  spark.stop()


if __name__ == "__main__":
  main()