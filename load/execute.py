import argparse
import sys
import os
import time
import logging
from psycopg2 import sql
from pyspark.sql import SparkSession

# Add the parent directory (etl/) to Python path to import utility
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utility.utility import setup_logger, format_duration

# Initialize logger
logger = setup_logger("load_logger", "load.log")


def create_spark_session():
    """Initialize Spark session with PostgreSQL JDBC driver."""
    try:
        spark = SparkSession.builder \
            .appName("SpotifyDataLoad") \
            .config("spark.jars", "../etl/jars/postgresql-42.7.3.jar") \
            .getOrCreate()
        logger.info("Spark session created successfully.")
        return spark
    except Exception as e:
        logger.error(f"Failed to create Spark session: {e}")
        raise


def create_postgres_tables(username, password, host, port, database):
    """Create PostgreSQL tables if they don't exist using psycopg2."""
    conn = None
    try:
        logger.info("Connecting to PostgreSQL to create tables...")
        conn = psycopg2.connect(
            dbname=database,
            user=username,
            password=password,
            host=host,
            port=port
        )
        cursor = conn.cursor()

        create_table_queries = [
            """
            CREATE TABLE IF NOT EXISTS master_table (
                track_id VARCHAR(50),
                track_name TEXT,
                track_popularity INTEGER,
                artist_id VARCHAR(50),
                artist_name TEXT,
                followers FLOAT,
                genres TEXT,
                artist_popularity INTEGER,
                danceability FLOAT,
                energy FLOAT,
                tempo FLOAT,
                related_ids TEXT[]
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS recommendation_exploded (
                id VARCHAR(50),
                related_id VARCHAR(50)
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS artist_track (
                id VARCHAR(50),
                artist_id VARCHAR(50)
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS track_metadata (
                id VARCHAR(50) PRIMARY KEY,
                name TEXT,
                popularity INTEGER,
                duration_ms INTEGER,
                danceability FLOAT,
                energy FLOAT,
                tempo FLOAT
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS artist_metadata (
                id VARCHAR(50) PRIMARY KEY,
                name TEXT,
                followers FLOAT,
                popularity INTEGER
            );
            """
        ]

        for query in create_table_queries:
            cursor.execute(query)
        conn.commit()
        logger.info("PostgreSQL tables created or verified successfully.")

    except Exception as e:
        logger.error(f"Error creating tables in PostgreSQL: {e}")
        raise
    finally:
        if conn:
            try:
                conn.close()
                logger.debug("PostgreSQL connection closed.")
            except Exception as e:
                logger.warning(f"Error closing connection: {e}")


def load_to_postgres(spark, input_dir, username, password, host, port, database):
    """Load Parquet files into PostgreSQL tables."""
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"
    connection_properties = {
        "user": username,
        "password": password,
        "driver": "org.postgresql.Driver"
    }

    tables = [
        ("stage2/master_table", "master_table"),
        ("stage3/recommendation_exploded", "recommendation_exploded"),
        ("stage3/artist_track", "artist_track"),
        ("stage3/track_metadata", "track_metadata"),
        ("stage3/artist_metadata", "artist_metadata")
    ]

    for parquet_path, table_name in tables:
        full_path = os.path.join(input_dir, parquet_path)
        try:
            if not os.path.exists(full_path):
                logger.warning(f"Parquet path does not exist: {full_path}")
                continue

            df = spark.read.parquet(full_path)
            mode = "append" if 'master' in table_name else "overwrite"

            df.write \
                .mode(mode) \
                .jdbc(url=jdbc_url, table=table_name, properties=connection_properties)

            logger.info(f"Successfully loaded {table_name} ({df.count()} rows) to PostgreSQL.")

        except Exception as e:
            logger.error(f"Error loading {table_name} from {full_path}: {e}")
            raise  # Fail fast on error


def main():
    parser = argparse.ArgumentParser(description="Load transformed Parquet data into PostgreSQL.")

    # Required arguments
    parser.add_argument("--input-dir", required=True, help="Root directory containing Parquet files")
    parser.add_argument("--username", required=True, help="PostgreSQL username")
    parser.add_argument("--password", required=True, help="PostgreSQL password")
    parser.add_argument("--host", required=True, help="PostgreSQL host (e.g., localhost)")
    parser.add_argument("--port", required=True, help="PostgreSQL port (e.g., 5432)")
    parser.add_argument("--database", required=True, help="PostgreSQL database name")

    args = parser.parse_args()

    # Validate input directory
    input_dir = args.input_dir
    if not os.path.exists(input_dir):
        logger.error(f"Input directory does not exist: {input_dir}")
        sys.exit(1)

    # Log start
    logger.info("Starting load process...")
    start_time = time.time()

    try:
        # Create Spark session
        spark = create_spark_session()

        # Create tables
        create_postgres_tables(
            username=args.username,
            password=args.password,
            host=args.host,
            port=args.port,
            database=args.database
        )

        # Load data
        load_to_postgres(
            spark=spark,
            input_dir=input_dir,
            username=args.username,
            password=args.password,
            host=args.host,
            port=args.port,
            database=args.database
        )

        # Final success log
        duration = format_duration(time.time() - start_time)
        logger.info(f"Load stage completed successfully in {duration}")

    except Exception as e:
        logger.error(f"Load stage failed: {e}")
        sys.exit(1)
    finally:
        # Stop Spark session
        try:
            spark.stop()
            logger.debug("Spark session stopped.")
        except:
            pass


if __name__ == "__main__":
    main()