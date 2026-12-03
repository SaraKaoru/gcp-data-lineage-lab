# part_08_marketing_web_payroll_alerts.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DateType, DecimalType, LongType, StringType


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
      SparkSession.builder.appName("Part08_MarketingWebPayrollAlerts")
      .getOrCreate()
  )

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 8: Marketing Response Processing, Web Analytics, Employee"
      " Payroll, Alert References ---"
  )

  # Table 69: Parsed Campaign Response Data
  df_raw = read_table(spark, "qwiklabs_bank.Campaign_Response_Raw")
  df_parsed = df_raw.select(
      "raw_response_id",
      "source_system",
      F.trim("raw_campaign_code").alias("raw_campaign_code"),
      F.trim("raw_customer_id").alias("raw_customer_id"),
      F.trim("response_type_raw").alias("response_type_code"),
      F.to_timestamp("response_timestamp_text").alias("response_timestamp"),
      F.trim("channel_raw").alias("channel_code"),
      F.trim("offer_code_raw").alias("offer_code"),
      F.col("response_value_text")
      .cast(DecimalType(18, 2))
      .alias("response_value"),
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Campaign_Response_Parsed")

  # Table 70: Response Type Reference
  df = spark.createDataFrame(
      [
          ("EMAIL OPEN", "Email Open", True, False),
          ("CLICK", "Click Through", True, False),
          ("CONVERT_COMP", "Conversion Completed", True, True),
          ("UNSUB", "Unsubscribed", False, False),
      ],
      [
          "response_type_code",
          "response_type_name",
          "is_positive_interaction",
          "is_conversion",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Response_Type_Reference",
  )

  # Table 71: Validated Campaign Response Data
  df_parsed = read_table(spark, "qwiklabs_bank.Campaign_Response_Parsed").alias("p")
  df_validated = (
      df_parsed.join(
          read_table(spark, "qwiklabs_bank.Marketing_Campaign_Reference").alias(
              "mc_ref"
          ),
          F.col("p.raw_campaign_code") == F.col("mc_ref.campaign_code"),
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm"),
          F.col("p.raw_customer_id") == F.col("cm.primary_raw_customer_id"),
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Response_Type_Reference").alias("rt_ref"),
          "response_type_code",
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Marketing_Channel_Reference").alias(
              "mch_ref"
          ),
          "channel_code",
          "left",
      )
      .select(
          "p.*",
          "mc_ref.campaign_code",
          "mc_ref.campaign_name",
          "cm.customer_master_id",
          F.col("cm.full_name").alias("customer_full_name"),
          "rt_ref.response_type_name",
          "rt_ref.is_positive_interaction",
          "rt_ref.is_conversion",
          "mch_ref.channel_name",
          F.when(F.col("cm.customer_master_id").isNull(), "Customer Not Found")
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Campaign_Response_Validated")

  # Table 72: Marketing Interaction Fact Table
  df_fact = (
      read_table(spark, "qwiklabs_bank.Campaign_Response_Validated")
      .filter(F.col("validation_status") == "Valid")
      .select(
          uuid_udf().alias("marketing_interaction_id"),
          F.col("raw_response_id").alias("source_response_id"),
          "source_system",
          "campaign_code",
          "customer_master_id",
          "channel_code",
          "response_type_code",
          "offer_code",
          "response_timestamp",
          F.to_date(F.from_utc_timestamp("response_timestamp", "CET")).alias(
              "response_date_warsaw"
          ),
          F.date_format(
              F.from_utc_timestamp("response_timestamp", "CET"), "HH:mm:ss"
          ).alias("response_time_warsaw"),
          "response_value",
          "validation_timestamp",
          "is_positive_interaction",
          "is_conversion",
      )
  )
  save_table(df_fact, "qwiklabs_bank.Marketing_Interaction")

  # Table 73: Raw Web Session Data
  df = spark.createDataFrame(
      [(
          "SESS001",
          "WebAnalytics",
          "CUST001",
          "vis_abc123",
          "dev_xyz789",
          "Mozilla/5.0...",
          "89.64.0.1",
          "2025-07-17 10:00:00",
          "2025-07-17 10:15:00",
          "Direct",
          "direct/none",
          "https://qwiklabs_bank.com/login",
          "desktop",
          "Windows",
          "Chrome",
          "PL",
          "Warsaw",
      )],
      [
          "raw_session_id",
          "source_system",
          "raw_customer_id",
          "visitor_id",
          "device_id",
          "user_agent_string",
          "ip_address_raw",
          "session_start_time_text",
          "session_end_time_text",
          "channel_raw",
          "source_medium_raw",
          "landing_page_url_raw",
          "device_category_raw",
          "operating_system_raw",
          "browser_raw",
          "geo_country_raw",
          "geo_city_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Web_Session_Raw",
  )

  # Table 74: Parsed Web Session Data
  df_parsed_web = (
      read_table(spark, "qwiklabs_bank.Web_Session_Raw")
      .select(
          "raw_session_id",
          "source_system",
          F.trim("raw_customer_id").alias("raw_customer_id"),
          "visitor_id",
          "device_id",
          "user_agent_string",
          F.sha2(F.col("ip_address_raw"), 256).alias("ip_address_hashed"),
          F.to_timestamp("session_start_time_text").alias(
              "session_start_timestamp"
          ),
          F.to_timestamp("session_end_time_text").alias(
              "session_end_timestamp"
          ),
          (
              F.to_timestamp("session_end_time_text").cast("long")
              - F.to_timestamp("session_start_time_text").cast("long")
          ).alias("session_duration_seconds"),
          F.trim("channel_raw").alias("acquisition_channel"),
          F.trim("source_medium_raw").alias("acquisition_source_medium"),
          "landing_page_url_raw",
          F.lower(F.trim("device_category_raw")).alias("device_category"),
          F.trim("operating_system_raw").alias("operating_system"),
          F.trim("browser_raw").alias("browser"),
          F.upper(F.trim("geo_country_raw")).alias("geo_country_code"),
          F.trim("geo_city_raw").alias("geo_city"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed_web, "qwiklabs_bank.Web_Session_Parsed")

  # Table 75: Raw Page View Data
  df = spark.createDataFrame(
      [
          (
              "PV001",
              "WebAnalytics",
              "SESS001",
              "https://qwiklabs_bank.com/login",
              "/login",
              "Login",
              "2025-07-17 10:00:05",
              "30",
              "",
              "",
              "",
          ),
          (
              "PV002",
              "WebAnalytics",
              "SESS001",
              "https://qwiklabs_bank.com/accounts",
              "/accounts",
              "My Accounts",
              "2025-07-17 10:00:45",
              "120",
              None,
              None,
              None,
          ),
      ],
      [
          "raw_page_view_id",
          "source_system",
          "raw_session_id",
          "page_url_raw",
          "page_path_raw",
          "page_title_raw",
          "view_timestamp_text",
          "time_spent_on_page_seconds_text",
          "event_category_raw",
          "event_action_raw",
          "event_label_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Page_View_Raw",
  )

  # Table 76: Parsed Page View Data
  df_parsed_page = (
      read_table(spark, "qwiklabs_bank.Page_View_Raw")
      .select(
          "raw_page_view_id",
          "source_system",
          "raw_session_id",
          "page_url_raw",
          "page_path_raw",
          F.trim("page_title_raw").alias("page_title"),
          F.to_timestamp("view_timestamp_text").alias("view_timestamp"),
          F.col("time_spent_on_page_seconds_text")
          .cast(LongType())
          .alias("time_spent_on_page_seconds"),
          F.trim("event_category_raw").alias("event_category"),
          F.trim("event_action_raw").alias("event_action"),
          F.trim("event_label_raw").alias("event_label"),
      )
      .withColumn("parsing_timestamp", F.current_timestamp())
  )
  save_table(df_parsed_page, "qwiklabs_bank.Page_View_Parsed")

  # Table 77: Raw Employee Payroll Data
  df = spark.createDataFrame(
      [(
          "PAY001",
          "HRMS",
          "EMP001",
          "2025-07-01",
          "2025-07-15",
          "2025-07-20",
          "5000.00",
          "3800.00",
          "80",
          "USD",
          "{'tax': 800, 'benefits': 400}",
          "{'401k_match': 250}",
          "Bi-weekly",
      )],
      [
          "raw_payroll_id",
          "source_system",
          "raw_employee_id",
          "pay_period_start_date_text",
          "pay_period_end_date_text",
          "pay_date_text",
          "gross_pay_text",
          "net_pay_text",
          "total_hours_worked_text",
          "currency_raw",
          "deductions_json",
          "contributions_json",
          "pay_frequency_raw",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Employee_Payroll_Raw",
  )

  # Table 78: Alert Type Reference
  df = spark.createDataFrame(
      [
          (
              "AML_HIGH_RISK_TXN",
              "AML High Risk Transaction",
              "Alert for high-risk transaction",
              "AML",
              "Transaction Monitoring",
              2,
              "Investigate Immediately",
          ),
          (
              "FRAUD_LOGIN_ATTEMPT",
              "Fraudulent Login Attempt",
              "Multiple failed login attempts",
              "Fraud",
              "Authentication Fraud",
              3,
              "Block Account Temporarily",
          ),
      ],
      [
          "alert_type_code",
          "alert_name",
          "alert_description",
          "category",
          "sub_category",
          "severity_level",
          "recommended_action",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Alert_Type_Reference",
  )

  # Table 79: Alert Status Reference
  df = spark.createDataFrame(
      [
          ("NEW", "Newly generated alert", True, False),
          ("OPEN", "Alert is being investigated", True, False),
          (
              "RESOLVED_ACTION_TAKEN",
              "Resolved after taking action",
              False,
              True,
          ),
          ("CLOSED", "Alert closed", False, True),
      ],
      [
          "alert_status_code",
          "status_description",
          "is_open_status",
          "is_closed_status",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Alert_Status_Reference",
  )

  spark.stop()


if __name__ == "__main__":
  main()