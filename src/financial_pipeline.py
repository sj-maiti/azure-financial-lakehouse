# Databricks notebook source
"""Lakeflow pipeline. Run in Azure Databricks, not as a standalone Python script."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

LANDING = spark.conf.get('finance.landing_path').rstrip('/')
CUSTOMER_SCHEMA = 'customer_id STRING, sequence LONG, segment STRING, effective_at TIMESTAMP'
TX_SCHEMA = 'transaction_id STRING, sequence LONG, customer_id STRING, branch_id STRING, amount DECIMAL(18,2), currency STRING, event_at TIMESTAMP'
CONTROL_SCHEMA = 'date DATE, branch_id STRING, currency STRING, count LONG, amount DECIMAL(18,2)'
CUSTOMER_RULE = "customer_id IS NOT NULL AND trim(customer_id) <> '' AND segment IS NOT NULL AND trim(segment) <> '' AND sequence > 0 AND effective_at IS NOT NULL AND _rescued_data IS NULL"
TX_RULE = "transaction_id IS NOT NULL AND trim(transaction_id) <> '' AND customer_id IS NOT NULL AND trim(customer_id) <> '' AND branch_id IS NOT NULL AND trim(branch_id) <> '' AND amount > 0 AND currency = 'INR' AND sequence > 0 AND event_at IS NOT NULL AND _rescued_data IS NULL"

def read_json(feed, schema):
    return (spark.readStream.format('cloudFiles').option('cloudFiles.format','json')
            .option('cloudFiles.schemaEvolutionMode','rescue').option('rescuedDataColumn','_rescued_data')
            .schema(schema).load(f'{LANDING}/{feed}'))

@dp.table(name='bronze_customers')
def bronze_customers(): return read_json('customers', CUSTOMER_SCHEMA)

@dp.table(name='bronze_transactions')
def bronze_transactions(): return read_json('transactions', TX_SCHEMA)

@dp.table(name='silver_customer_events')
@dp.expect_or_drop('valid_customer', CUSTOMER_RULE)
def silver_customer_events(): return spark.readStream.table('bronze_customers')

@dp.table(name='quarantine_customers')
def quarantine_customers():
    return spark.readStream.table('bronze_customers').where(F.expr(f'NOT coalesce(({CUSTOMER_RULE}), false)'))

@dp.table(name='silver_transaction_events')
@dp.expect_or_drop('valid_transaction', TX_RULE)
def silver_transaction_events(): return spark.readStream.table('bronze_transactions')

@dp.table(name='quarantine_transactions')
def quarantine_transactions():
    return spark.readStream.table('bronze_transactions').where(F.expr(f'NOT coalesce(({TX_RULE}), false)'))

# Contract: each (business key, sequence) identifies exactly one immutable payload.
# The same event may be delivered again. Out-of-order customer updates are supported.
dp.create_streaming_table('silver_customer_history')
dp.create_auto_cdc_flow(target='silver_customer_history', source='silver_customer_events',
                        keys=['customer_id'], sequence_by=F.col('sequence'),
                        except_column_list=['sequence','_rescued_data'], stored_as_scd_type=2)

@dp.materialized_view(name='silver_transactions')
def silver_transactions():
    w=Window.partitionBy('transaction_id').orderBy(F.col('sequence').desc())
    return (spark.read.table('silver_transaction_events').withColumn('_rn',F.row_number().over(w))
            .where('_rn = 1').drop('_rn','_rescued_data'))

@dp.materialized_view(name='gold_daily_branch')
def gold_daily_branch():
    return (spark.read.table('silver_transactions').withColumn('date',F.to_date('event_at'))
            .groupBy('date','branch_id','currency').agg(F.count('*').alias('actual_count'),F.sum('amount').alias('actual_amount')))

@dp.materialized_view(name='expected_control_totals')
def expected_control_totals():
    return (spark.read.schema(CONTROL_SCHEMA).json(f'{LANDING}/controls').dropDuplicates()
            .withColumnRenamed('count','expected_count').withColumnRenamed('amount','expected_amount'))

@dp.materialized_view(name='gold_reconciliation')
@dp.expect('control_matches', "status = 'PASS'")
def gold_reconciliation():
    actual=spark.read.table('gold_daily_branch'); expected=spark.read.table('expected_control_totals')
    return (actual.join(expected,['date','branch_id','currency'],'full')
            .withColumn('status',F.when((F.col('actual_count')==F.col('expected_count')) &
                                        (F.col('actual_amount')==F.col('expected_amount')),'PASS').otherwise('FAIL')))
