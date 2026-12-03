# part_09_web_payroll_alert_processing.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, BooleanType, DateType, DecimalType, LongType, StringType


# --- Helper Functions ---
def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def main():
  spark = SparkSession.builder.appName(
      "Part09_WebPayrollAlertProcessing"
  ).getOrCreate()

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 9: Web Analytics Validation, Employee Payroll Processing,"
      " Alerts, ATM Master ---"
  )

  # Table 80: Validated Web Session Data
  df_parsed = read_table(spark, "qwiklabs_bank.Web_Session_Parsed").alias("p")
  df_cust_master = read_table(spark, "qwiklabs_bank.Customer_Master").alias(
      "cm"
  )
  df_validated = (
      df_parsed.join(
          df_cust_master,
          F.col("p.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .select(
          "p.*",
          "cm.customer_master_id",
          F.when(
              F.col("p.session_start_timestamp").isNull(),
              "Invalid Session Start Timestamp",
          )
          .when(
              F.col("p.raw_customer_id").isNotNull()
              & F.col("cm.customer_master_id").isNull(),
              "Identified Customer Not Found",
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Web_Session_Validated")

  # Table 81: Validated Page View Data
  df_page_parsed = read_table(spark, "qwiklabs_bank.Page_View_Parsed").alias(
      "p"
  )
  df_session_validated = read_table(
      spark, "qwiklabs_bank.Web_Session_Validated"
  ).alias("ws_v")
  df_validated_page = (
      df_page_parsed.join(
          df_session_validated,
          F.col("p.raw_session_id") == F.col("ws_v.raw_session_id"),
      )
      .select(
          "p.*",
          F.when(
              F.col("ws_v.raw_session_id").isNull(), "Parent Session Not Found"
          )
          .when(F.col("p.view_timestamp").isNull(), "Invalid View Timestamp")
          .when(
              F.col("p.view_timestamp") < F.col("ws_v.session_start_timestamp"),
              "View Timestamp Outside Session",
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated_page, "qwiklabs_bank.Page_View_Validated")

  # Table 83: Parsed Employee Payroll Data
  df_raw_payroll = read_table(spark, "qwiklabs_bank.Employee_Payroll_Raw")
  df_parsed_payroll = df_raw_payroll.select(
      "raw_payroll_id",
      "source_system",
      F.trim("raw_employee_id").alias("raw_employee_id"),
      F.to_date("pay_period_start_date_text").alias("pay_period_start_date"),
      F.to_date("pay_period_end_date_text").alias("pay_period_end_date"),
      F.to_date("pay_date_text").alias("pay_date"),
      F.col("gross_pay_text")
      .cast(DecimalType(18, 2))
      .alias("gross_pay_amount"),
      F.col("net_pay_text").cast(DecimalType(18, 2)).alias("net_pay_amount"),
      F.col("total_hours_worked_text")
      .cast(DecimalType(10, 2))
      .alias("total_hours_worked"),
      F.upper(F.trim("currency_raw")).alias("currency_code"),
      "deductions_json",
      "contributions_json",
      F.trim("pay_frequency_raw").alias("pay_frequency"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed_payroll, "qwiklabs_bank.Employee_Payroll_Parsed")

  # Table 84: Validated Employee Payroll Data
  df_parsed = read_table(spark, "qwiklabs_bank.Employee_Payroll_Parsed").alias(
      "p"
  )
  df_emp_master = read_table(spark, "qwiklabs_bank.Employee_Master").alias("em")
  df_currency_ref = read_table(spark, "qwiklabs_bank.Currency_Reference").alias(
      "cur_ref"
  )
  df_validated_payroll = (
      df_parsed.join(
          df_emp_master,
          F.col("p.raw_employee_id") == F.col("em.primary_raw_employee_id"),
          "left",
      )
      .join(F.broadcast(df_currency_ref), "currency_code", "left")
      .select(
          "p.*",
          "em.employee_master_id",
          F.col("em.full_name").alias("employee_full_name"),
          "cur_ref.currency_name",
          F.when(F.col("em.employee_master_id").isNull(), "Employee Not Found")
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated_payroll, "qwiklabs_bank.Employee_Payroll_Validated")

  # Table 85: Payroll Fact Table
  df_fact = (
      read_table(spark, "qwiklabs_bank.Employee_Payroll_Validated")
      .filter(F.col("validation_status") == "Valid")
      .select(
          uuid_udf().alias("payroll_fact_id"),
          F.col("raw_payroll_id").alias("source_payroll_id"),
          "source_system",
          "employee_master_id",
          "pay_period_start_date",
          "pay_period_end_date",
          "pay_date",
          "pay_frequency",
          "currency_code",
          "total_hours_worked",
          "gross_pay_amount",
          "net_pay_amount",
          (F.col("gross_pay_amount") - F.col("net_pay_amount")).alias(
              "total_deductions_amount"
          ),
          "validation_timestamp",
      )
  )
  save_table(df_fact, "qwiklabs_bank.Payroll_Fact")

  # Table 86: Raw Alert Data
  df = spark.createDataFrame(
      [(
          "ALERT001",
          "FraudDetection",
          "AML_HIGH_RISK_TXN",
          "2025-07-17 10:05:00",
          "High",
          "NEW",
          "CUST001",
          "ACC001",
          "TXN001",
          "",
          "{'reason': 'Large cash-out after deposit'}",
          "RULE123",
          "EMP002",
          "AML_QUEUE",
      )],
      [
          "raw_alert_id",
          "source_system",
          "alert_type_code_raw",
          "alert_timestamp_text",
          "severity_raw",
          "status_raw",
          "raw_customer_id",
          "raw_account_id",
          "raw_transaction_id",
          "raw_card_id",
          "alert_details_json",
          "rule_id_raw",
          "assigned_user_raw",
          "queue_name_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Alert_Raw",
  )

  # Table 87: Parsed Alert Data
  df_parsed_alert = (
      read_table(spark, "qwiklabs_bank.Alert_Raw")
      .select(
          "raw_alert_id",
          "source_system",
          F.trim("alert_type_code_raw").alias("alert_type_code"),
          F.to_timestamp("alert_timestamp_text").alias("alert_timestamp"),
          F.trim("severity_raw").alias("severity"),
          F.trim("status_raw").alias("alert_status_code"),
          F.trim("raw_customer_id").alias("raw_customer_id"),
          F.trim("raw_account_id").alias("raw_account_id"),
          F.trim("raw_transaction_id").alias("raw_transaction_id"),
          F.trim("raw_card_id").alias("raw_card_id"),
          "alert_details_json",
          F.trim("rule_id_raw").alias("rule_id"),
          F.trim("assigned_user_raw").alias("raw_assigned_employee_id"),
          F.trim("queue_name_raw").alias("queue_name"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed_alert, "qwiklabs_bank.Alert_Parsed")

  # Table 88: Validated Alert Data
  df_parsed = read_table(spark, "qwiklabs_bank.Alert_Parsed").alias("p")
  df_txn_check = (
      read_table(spark, "qwiklabs_bank.Transaction_Data_Enriched")
      .select("raw_transaction_id")
      .distinct()
      .alias("tx_chk")
  )
  df_validated_alert = (
      df_parsed.join(
          read_table(spark, "qwiklabs_bank.Alert_Type_Reference").alias(
              "at_ref"
          ),
          "alert_type_code",
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Alert_Status_Reference").alias(
              "as_ref"
          ),
          "alert_status_code",
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm"),
          F.col("p.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Account_Master").alias("am"),
          F.col("p.raw_account_id") == F.col("am.primary_raw_account_id"),
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Card_Master").alias("card_m"),
          F.col("p.raw_card_id") == F.col("card_m.primary_raw_card_id"),
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Employee_Master").alias("em"),
          F.col("p.raw_assigned_employee_id")
          == F.col("em.primary_raw_employee_id"),
          "left",
      )
      .join(df_txn_check, "raw_transaction_id", "left")
      .select(
          "p.*",
          F.col("at_ref.alert_type_code").alias("linked_alert_type_code"),
          "at_ref.alert_name",
          F.col("at_ref.category").alias("alert_category"),
          "at_ref.severity_level",
          F.col("as_ref.status_description").alias("alert_status_description"),
          F.col("as_ref.is_open_status"),
          "cm.customer_master_id",
          "am.account_master_id",
          "card_m.card_master_id",
          F.col("em.employee_master_id").alias("assigned_employee_master_id"),
          F.when(F.col("at_ref.alert_type_code").isNull(), "Invalid Alert Type")
          .when(
              F.col("p.raw_transaction_id").isNotNull()
              & F.col("tx_chk.raw_transaction_id").isNull(),
              "Linked Transaction Not Found",
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated_alert, "qwiklabs_bank.Alert_Validated")

  # Table 89: Alert Fact Table
  df_fact_alert = (
      read_table(spark, "qwiklabs_bank.Alert_Validated")
      .filter(F.col("validation_status") == "Valid")
      .select(
          uuid_udf().alias("alert_fact_id"),
          F.col("raw_alert_id").alias("source_alert_id"),
          "source_system",
          "alert_type_code",
          "alert_timestamp",
          F.from_utc_timestamp("alert_timestamp", "CET").alias(
              "alert_datetime_warsaw"
          ),
          "severity_level",
          "alert_status_code",
          "customer_master_id",
          "account_master_id",
          F.col("raw_transaction_id").alias("linked_raw_transaction_id"),
          "card_master_id",
          "assigned_employee_master_id",
          "rule_id",
          "queue_name",
          "alert_category",
          "is_open_status",
          "validation_timestamp",
      )
  )
  save_table(df_fact_alert, "qwiklabs_bank.Alert_Fact")

  # Table 90: ATM Master Table
  df = spark.createDataFrame(
      [(
          "ATM001",
          "ATM-SN-12345",
          "",
          "B001",
          52.2297,
          21.0122,
          "Diebold Nixdorf",
          "DN200",
          "2022-01-01",
          "ACTIVE",
          ["Withdrawal", "Deposit"],
          ["PLN", "EUR"],
          True,
          True,
          "2025-07-01",
      )],
      [
          "atm_master_id",
          "atm_identifier",
          "location_address_master_id",
          "branch_code",
          "latitude",
          "longitude",
          "manufacturer_name",
          "model_name",
          "install_date",
          "status_code",
          "supported_functions",
          "currency_supported_array",
          "is_deposit_capable",
          "is_withdrawal_capable",
          "last_maintenance_date",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.ATM_Master",
  )

  spark.stop()


if __name__ == "__main__":
  main()