import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, approx_count_distinct, session_window,
    current_timestamp, to_json, struct, date_format, to_date, max as spark_max, min as spark_min
)
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# PostgreSQL credentials from environment variables
DB_URL = os.getenv("DB_URL")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

def write_to_postgres(df, epoch_id, table_name):
    """
    Writes a micro-batch dataframe to PostgreSQL using an upsert logic via JDBC or 
    generic insert. Since generic JDBC doesn't support UPSERT natively for Postgres,
    we have to either use raw psycopg2 or overwrite/append. 
    A robust way in Spark to do true upsert without external libs is tricky, 
    but we can write a custom foreachBatch using psycopg2.
    For simplicity, we will use pandas and postgres insert with conflict updates 
    using the sqlalchemy / psycopg2 driver or executing raw SQL.
    Since pandas is installed, we can convert batch to pandas and do raw inserts.
    """
    import psycopg2
    import psycopg2.extras
    
    # Parse connection string from JDBC URL (format: jdbc:postgresql://db:5432/stream_data)
    # Just grabbing the parts assuming db:5432/stream_data
    db_host = "db"
    db_port = "5432"
    db_database = os.getenv("DB_NAME", "stream_data")

    # If df is empty, don't try to insert
    if df.count() == 0:
        return
        
    records = df.collect()
    
    conn = psycopg2.connect(
        host=db_host,
        port=db_port,
        database=db_database,
        user=DB_USER,
        password=DB_PASSWORD
    )
    cursor = conn.cursor()
    
    try:
        if table_name == "page_view_counts":
            # window(start, end), page_url, count
            query = """
                INSERT INTO page_view_counts (window_start, window_end, page_url, view_count)
                VALUES %s
                ON CONFLICT (window_start, page_url) 
                DO UPDATE SET view_count = EXCLUDED.view_count;
            """
            values = [(r['window']['start'], r['window']['end'], r['page_url'], r['count']) for r in records]
            psycopg2.extras.execute_values(cursor, query, values)

        elif table_name == "active_users":
            # window(start, end), approx_count_distinct(user_id)
            query = """
                INSERT INTO active_users (window_start, window_end, active_user_count)
                VALUES %s
                ON CONFLICT (window_start) 
                DO UPDATE SET active_user_count = EXCLUDED.active_user_count;
            """
            values = [(r['window']['start'], r['window']['end'], r['approx_count_distinct(user_id)']) for r in records]
            psycopg2.extras.execute_values(cursor, query, values)
            
        elif table_name == "user_sessions":
            # session_window(start, end), user_id, session_start_time, session_end_time, duration
            query = """
                INSERT INTO user_sessions (user_id, session_start_time, session_end_time, session_duration_seconds)
                VALUES %s
                ON CONFLICT (user_id) 
                DO UPDATE SET 
                    session_start_time = EXCLUDED.session_start_time,
                    session_end_time = EXCLUDED.session_end_time,
                    session_duration_seconds = EXCLUDED.session_duration_seconds;
            """
            values = [(
                r['user_id'], 
                r['session_start_time'], 
                r['session_end_time'], 
                r['session_duration_seconds']
            ) for r in records]
            psycopg2.extras.execute_values(cursor, query, values)
            
        conn.commit()
    except Exception as e:
        print(f"Error inserting into {table_name}: {e}")
        conn.rollback()
    finally:
        cursor.close()
        conn.close()

def main():
    spark = SparkSession.builder \
        .appName("RealTimeUserActivityPipeline") \
        .getOrCreate()

    # Define schema for input JSON
    schema = StructType([
        StructField("event_time", TimestampType(), True),
        StructField("user_id", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("event_type", StringType(), True)
    ])

    # 1. Consume from Kafka
    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", "user_activity") \
        .option("startingOffsets", "earliest") \
        .load()

    # Parse JSON and apply schema
    parsed_df = raw_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # Add watermarking (2 minutes late data allowed)
    watermarked_df = parsed_df.withWatermark("event_time", "2 minutes")

    # ========================================================
    # QUERY 1: Tumbling Window (page_view_counts)
    # Window: 1 minute, counting 'page_view' events
    # ========================================================
    page_views_df = watermarked_df \
        .filter(col("event_type") == "page_view") \
        .groupBy(
            window("event_time", "1 minute"),
            "page_url"
        ) \
        .count()

    query_page_views = page_views_df.writeStream \
        .foreachBatch(lambda df, batch_id: write_to_postgres(df, batch_id, "page_view_counts")) \
        .outputMode("update") \
        .option("checkpointLocation", "/tmp/checkpoints/page_views") \
        .start()

    # ========================================================
    # QUERY 2: Sliding Window (active_users)
    # Window: 5 minutes sliding every 1 minute
    # ========================================================
    active_users_df = watermarked_df \
        .groupBy(
            window("event_time", "5 minutes", "1 minute")
        ) \
        .agg(approx_count_distinct("user_id"))

    query_active_users = active_users_df.writeStream \
        .foreachBatch(lambda df, batch_id: write_to_postgres(df, batch_id, "active_users")) \
        .outputMode("update") \
        .option("checkpointLocation", "/tmp/checkpoints/active_users") \
        .start()

    # ========================================================
    # QUERY 3: Stateful Transformation (user_sessions)
    # Session window with a 15-minute gap
    # ========================================================
    sessions_df = watermarked_df \
        .groupBy(
            session_window("event_time", "15 minutes"),
            "user_id"
        ) \
        .agg(
            spark_min("event_time").alias("session_start_time"),
            spark_max("event_time").alias("session_end_time")
        ) \
        .withColumn("session_duration_seconds", 
                   (col("session_end_time").cast("long") - col("session_start_time").cast("long")))

    query_sessions = sessions_df.writeStream \
        .foreachBatch(lambda df, batch_id: write_to_postgres(df, batch_id, "user_sessions")) \
        .outputMode("append") \
        .option("checkpointLocation", "/tmp/checkpoints/user_sessions") \
        .start()

    # ========================================================
    # QUERY 4: Write to Data Lake (Parquet)
    # Partitioned by event_date
    # ========================================================
    data_lake_df = parsed_df.withColumn("event_date", to_date(col("event_time")))
    
    query_lake = data_lake_df.writeStream \
        .format("parquet") \
        .option("path", "/opt/spark/data/lake") \
        .option("checkpointLocation", "/tmp/checkpoints/data_lake") \
        .partitionBy("event_date") \
        .start()

    # ========================================================
    # QUERY 5: Publish enriched events to Kafka
    # ========================================================
    enriched_df = parsed_df \
        .withColumn("processing_time", current_timestamp()) \
        .select(to_json(struct("*")).alias("value"))

    query_kafka = enriched_df.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", "enriched_activity") \
        .option("checkpointLocation", "/tmp/checkpoints/enriched_kafka") \
        .start()

    # Wait for completion
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
