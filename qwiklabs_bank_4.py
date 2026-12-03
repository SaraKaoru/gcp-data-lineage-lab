# part_04_employee_transaction_mastering.py

import uuid
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, StringType


def save_table(df, table_name):
  print(f"Saving table: {table_name}")
  df.write.format("bigquery").mode("overwrite").option(
      "writeMethod", "direct"
  ).option("table", table_name).save(table_name)


def read_table(spark, table_name):
  return spark.read.format("bigquery").option("table", table_name).load()


def main():
  spark = SparkSession.builder.appName(
      "Part04_EmployeeTransactionMastering"
  ).getOrCreate()

  uuid_udf = F.udf(lambda: str(uuid.uuid4()), StringType())
  spark.udf.register("uuid", uuid_udf)

  print(
      "--- Part 4: Employee Validation & Master, Hierarchy, Transaction"
      " Validation & Enrichment ---"
  )

  # Table 32: Employee_Data_Validated
  df_parsed = read_table(spark, "qwiklabs_bank.Employee_Data_Parsed").alias("p")
  df_emp_status_ref = read_table(
      spark, "qwiklabs_bank.Employment_Status_Reference"
  ).alias("es_ref")
  df_dept_ref = read_table(spark, "qwiklabs_bank.Department_Reference").alias(
      "d_ref"
  )
  df_job_ref = read_table(spark, "qwiklabs_bank.Job_Title_Reference").alias(
      "jt_ref"
  )
  df_branch = read_table(spark, "qwiklabs_bank.Branch_Details").alias("b")
  df_parsed = df_parsed.withColumnRenamed("branch_id", "raw_branch_id")
  df_validated = (
      df_parsed.join(
          F.broadcast(df_emp_status_ref), "employment_status_code", "left"
      )
      .join(
          F.broadcast(df_dept_ref),
          F.col("p.department_text") == F.col("d_ref.department_name"),
          "left",
      )
      .join(
          F.broadcast(df_job_ref),
          F.col("p.job_title_text") == F.col("jt_ref.job_title_name"),
          "left",
      )
      .join(df_branch, F.col("p.raw_branch_id") == F.col("b.branch_id"), "left")
      .select(
          "p.*",
          "jt_ref.job_title_code",
          "jt_ref.job_title_name",
          "d_ref.department_code",
          "d_ref.department_name",
          F.col("es_ref.status_description").alias(
              "employment_status_description"
          ),
          "es_ref.is_currently_employed",
          F.col("b.branch_name").alias("primary_branch_name"),
          F.when(
              F.col("p.employment_status_code").isNull(),
              "Invalid Employment Status",
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated, "qwiklabs_bank.Employee_Data_Validated")

  # Table 33: Employee_Master
  df_validated_emp = read_table(
      spark, "qwiklabs_bank.Employee_Data_Validated"
  ).filter(F.col("validation_status") == "Valid")
  df_master = (
      df_validated_emp.groupBy(
          "raw_employee_id",
          "source_system",
          "first_name",
          "last_name",
          "gender",
          "date_of_birth",
          "job_title_code",
          "job_title_name",
          "department_code",
          "department_name",
          "hire_date",
          "termination_date",
          "employment_status_code",
          "is_currently_employed",
          "work_email",
          "raw_branch_id",
          "primary_branch_name",
      )
      .agg(
          F.min("validation_timestamp").alias("created_timestamp"),
          F.max("validation_timestamp").alias("last_updated_timestamp"),
      )
      .withColumn("employee_master_id", uuid_udf())
      .withColumn(
          "full_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name"))
      )
      .select(
          "employee_master_id",
          F.col("raw_employee_id").alias("primary_raw_employee_id"),
          "source_system",
          "first_name",
          "last_name",
          "full_name",
          "gender",
          "date_of_birth",
          "job_title_code",
          "job_title_name",
          "department_code",
          "department_name",
          "hire_date",
          "termination_date",
          "employment_status_code",
          "is_currently_employed",
          "work_email",
          F.col("raw_branch_id").alias("primary_branch_id"),
          "primary_branch_name",
          "created_timestamp",
          "last_updated_timestamp",
      )
  )
  save_table(df_master, "qwiklabs_bank.Employee_Master")

  # Table 34: Employee_Hierarchy_Link
  df_emp_validated = read_table(
      spark, "qwiklabs_bank.Employee_Data_Validated"
  ).alias("emp_v")
  df_emp_master = read_table(spark, "qwiklabs_bank.Employee_Master").alias(
      "emp"
  )
  df_mgr_master = read_table(spark, "qwiklabs_bank.Employee_Master").alias(
      "mgr"
  )
  df_hierarchy = (
      df_emp_validated.filter(
          (F.col("validation_status") == "Valid")
          & (F.col("manager_raw_employee_id").isNotNull())
      )
      .join(
          df_emp_master,
          F.col("emp_v.raw_employee_id")
          == F.col("emp.primary_raw_employee_id"),
      )
      .join(
          df_mgr_master,
          F.col("emp_v.manager_raw_employee_id")
          == F.col("mgr.primary_raw_employee_id"),
          "left",
      )
      .select(
          F.col("emp.employee_master_id"),
          F.col("mgr.employee_master_id").alias("manager_employee_master_id"),
          F.col("emp_v.validation_timestamp").alias("effective_from_timestamp"),
      )
      .distinct()
  )
  save_table(df_hierarchy, "qwiklabs_bank.Employee_Hierarchy_Link")

  # Table 35: Transaction_Data_Validated
  df_parsed = read_table(spark, "qwiklabs_bank.Transaction_Data_Parsed").alias(
      "p"
  )
  df_acct_master = read_table(spark, "qwiklabs_bank.Account_Master").alias(
      "acc_m"
  )
  df_txn_type_ref = read_table(
      spark, "qwiklabs_bank.Transaction_Type_Reference"
  ).alias("tt_ref")
  df_currency_ref = read_table(spark, "qwiklabs_bank.Currency_Reference").alias(
      "cur_ref"
  )
  df_validated_txn = (
      df_parsed.join(
          df_acct_master,
          F.col("p.raw_account_id") == F.col("acc_m.primary_raw_account_id"),
          "left",
      )
      .join(
          df_acct_master.withColumnRenamed(
              "account_master_id", "contra_account_master_id"
          )
          .withColumnRenamed(
              "primary_raw_account_id", "primary_raw_contra_account_id"
          )
          .alias("contra_acc_m"),
          F.col("p.raw_contra_account_id")
          == F.col("contra_acc_m.primary_raw_contra_account_id"),
          "left",
      )
      .join(F.broadcast(df_txn_type_ref), "transaction_type_code", "left")
      .join(F.broadcast(df_currency_ref), "currency_code", "left")
      .select(
          "p.*",
          "acc_m.account_master_id",
          "contra_acc_m.contra_account_master_id",
          "tt_ref.transaction_type_description",
          "tt_ref.financial_impact",
          "tt_ref.category",
          "cur_ref.currency_name",
          F.when(
              F.col("acc_m.account_master_id").isNull(),
              "Primary Account Not Found",
          )
          .otherwise("Valid")
          .alias("validation_status"),
      )
      .withColumn("validation_timestamp", F.current_timestamp())
  )
  save_table(df_validated_txn, "qwiklabs_bank.Transaction_Data_Validated")

  # Table 36: Transaction_Data_Enriched
  df_validated = (
      read_table(spark, "qwiklabs_bank.Transaction_Data_Validated")
      .alias("tv")
      .filter(F.col("validation_status") == "Valid")
  )
  df_enriched = (
      df_validated.join(
          read_table(spark, "qwiklabs_bank.Account_Master").alias("am"),
          "account_master_id",
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Customer_Account_Link").alias("cal"),
          "account_master_id",
          "left",
      )
      .join(
          read_table(spark, "qwiklabs_bank.Customer_Master").alias("cm"),
          "customer_master_id",
          "left",
      )
      .select(
          "tv.raw_transaction_id",
          F.col("tv.source_system").alias("transaction_source_system"),
          "tv.account_master_id",
          "am.account_type_code",
          "am.account_type_name",
          F.col("am.product_category").alias("account_product_category"),
          "tv.contra_account_master_id",
          "cal.customer_master_id",
          F.col("cm.full_name").alias("customer_full_name"),
          F.col("cm.status_code").alias("customer_status_code"),
          "tv.transaction_type_code",
          "tv.transaction_type_description",
          "tv.financial_impact",
          "tv.transaction_amount",
          "tv.currency_code",
          "tv.transaction_timestamp",
          F.to_date("tv.transaction_timestamp").alias("transaction_date"),
          "tv.posting_date",
          F.col("tv.description_raw").alias("transaction_description"),
          F.col("tv.merchant_name_raw").alias("merchant_name"),
          F.col("tv.merchant_category_code_raw").alias(
              "merchant_category_code"
          ),
          "tv.transaction_channel",
          F.col("tv.validation_status").alias("transaction_validation_status"),
          F.col("tv.validation_timestamp").alias(
              "transaction_validation_timestamp"
          ),
      )
      .withColumn("enrichment_timestamp", F.current_timestamp())
  )
  save_table(df_enriched, "qwiklabs_bank.Transaction_Data_Enriched")

  # Table 37: Loan_Type_Reference
  df = spark.createDataFrame(
      [
          ("MTG_FIX", "Mortgage Fixed Rate", "Loans", True, 180, 360),
          ("PERS_UNS", "Personal Unsecured Loan", "Loans", False, 12, 60),
      ],
      [
          "loan_type_code",
          "loan_type_name",
          "product_category",
          "is_secured",
          "typical_term_months_min",
          "typical_term_months_max",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Loan_Type_Reference",
  )

  # Table 38: Loan_Status_Reference
  df = spark.createDataFrame(
      [
          (
              "APPLIED",
              "Application submitted",
              "Application",
              True,
              False,
              False,
          ),
          ("FUNDED", "Loan funded and active", "Active", False, True, False),
          ("PAID_OFF", "Loan fully paid", "Closed", False, False, True),
      ],
      [
          "loan_status_code",
          "status_description",
          "status_category",
          "is_application_status",
          "is_active_loan_status",
          "is_closed_status",
      ],
  )
  save_table(
      df.withColumn("load_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Loan_Status_Reference",
  )

  # Table 39: Raw_Loan_Application_Data
  df = spark.createDataFrame(
      [(
          "APP001",
          "BranchLOS",
          "CUST001",
          "MTG_FIX",
          "500000.00",
          "360",
          "USD",
          "Purchase Home",
          "2025-06-01",
          "APPLIED",
          "Branch",
          "EMP002",
      )],
      [
          "raw_application_id",
          "source_system",
          "raw_customer_ids",
          "loan_type_raw",
          "requested_amount_text",
          "requested_term_months_text",
          "currency_raw",
          "purpose_raw",
          "application_date_text",
          "status_raw",
          "channel_raw",
          "raw_employee_id_agent",
      ],
  )
  save_table(
      df.withColumn("ingestion_timestamp", F.current_timestamp()),
      "qwiklabs_bank.Loan_Application_Raw",
  )

  # Table 40: Parsed_Loan_Application_Data
  df_raw = read_table(spark, "qwiklabs_bank.Loan_Application_Raw")
  df_parsed = df_raw.select(
      "raw_application_id",
      "source_system",
      F.split("raw_customer_ids", ",").alias("raw_customer_id_array"),
      F.upper("loan_type_raw").alias("loan_type_code"),
      F.col("requested_amount_text")
      .cast(DecimalType(18, 2))
      .alias("requested_amount"),
      F.col("requested_term_months_text")
      .cast("int")
      .alias("requested_term_months"),
      F.upper("currency_raw").alias("currency_code"),
      F.col("purpose_raw").alias("loan_purpose"),
      F.to_date("application_date_text").alias("application_date"),
      F.upper("status_raw").alias("application_status_code"),
      F.col("channel_raw").alias("application_channel"),
      "raw_employee_id_agent",
      F.col("ingestion_timestamp").alias("raw_ingestion_timestamp"),
  ).withColumn("parsing_timestamp", F.current_timestamp())
  save_table(df_parsed, "qwiklabs_bank.Loan_Application_Parsed")

  spark.stop()


if __name__ == "__main__":
  main()