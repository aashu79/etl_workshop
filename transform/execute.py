#!/usr/bin/env python3

import argparse
import sys
import os
import time


sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utility.utility import setup_logger, format_duration


logger = setup_logger("transform_logger", "transform.log")

from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F


def create_spark_session():
    """Create or get Spark session."""
    try:
        spark = SparkSession.builder \
            .appName("SpotifyDataTransform") \
            .getOrCreate()
        logger.info("Spark session created successfully.")
        return spark
    except Exception as e:
        logger.error(f"Failed to create Spark session: {e}")
        raise


def load_and_clean(spark, input_dir, output_dir):
    """Load raw CSV and JSON files, apply schema, and save as Parquet (Stage 1)."""
    logger.info("Starting Stage 1: Loading and cleaning raw data...")

    artists_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("followers", T.FloatType(), True),
        T.StructField("genres", T.StringType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(), True)
    ])

    recommendation_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("related_ids", T.ArrayType(T.StringType()), True)
    ])

    tracks_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(), True),
        T.StructField("duration_ms", T.IntegerType(), True),
        T.StructField("explicit", T.IntegerType(), True),
        T.StructField("artists", T.StringType(), True),
        T.StructField("id_artists", T.StringType(), True),
        T.StructField("release_date", T.StringType(), True),
        T.StructField("danceability", T.FloatType(), True),
        T.StructField("energy", T.FloatType(), True),
        T.StructField("key", T.IntegerType(), True),
        T.StructField("loadness", T.FloatType(), True),
        T.StructField("mode", T.IntegerType(), True),
        T.StructField("speechiness", T.FloatType(), True),
        T.StructField("acounticness", T.FloatType(), True),
        T.StructField("instrumentalness", T.FloatType(), True),
        T.StructField("liveness", T.FloatType(), True),
        T.StructField("valence", T.FloatType(), True),
        T.StructField("tempo", T.FloatType(), True),
        T.StructField("time_signature", T.IntegerType(), True)
    ])

    try:
        
        artists_path = os.path.join(input_dir, "artists.csv")
        recommendation_path = os.path.join(input_dir, "dict_artists_fixed.json")
        tracks_path = os.path.join(input_dir, "tracks.csv")

        if not os.path.exists(artists_path):
            logger.error(f"Artists CSV not found: {artists_path}")
            raise FileNotFoundError(f"Missing file: {artists_path}")
        if not os.path.exists(recommendation_path):
            logger.error(f"Recommendation JSON not found: {recommendation_path}")
            raise FileNotFoundError(f"Missing file: {recommendation_path}")
        if not os.path.exists(tracks_path):
            logger.error(f"Tracks CSV not found: {tracks_path}")
            raise FileNotFoundError(f"Missing file: {tracks_path}")

        artists_df = spark.read.schema(artists_schema).csv(artists_path, header=True)
        recommendation_df = spark.read.schema(recommendation_schema).json(recommendation_path)
        tracks_df = spark.read.schema(tracks_schema).csv(tracks_path, header=True)

        
        stage1_dir = os.path.join(output_dir, "stage1")
        os.makedirs(stage1_dir, exist_ok=True)

        artists_df.write.mode("overwrite").parquet(os.path.join(stage1_dir, "artists"))
        recommendation_df.write.mode("overwrite").parquet(os.path.join(stage1_dir, "recommendation"))
        tracks_df.write.mode("overwrite").parquet(os.path.join(stage1_dir, "tracks"))

        logger.info("Stage 1 completed: Cleaned data saved to Parquet.")
        return artists_df, recommendation_df, tracks_df

    except Exception as e:
        logger.error(f"Error in load_and_clean: {e}")
        raise


def create_master_table(output_dir, artists_df, recommendation_df, tracks_df):
    """Create master_table by joining tracks, artists, and recommendations (Stage 2)."""
    logger.info("Starting Stage 2: Creating master table...")

    try:
        tracks_df = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"), T.ArrayType(T.StringType())))
        tracks_exploded = tracks_df.select("id", "name", "popularity", "id_artists_array") \
                                   .withColumn("artist_id", F.explode("id_artists_array"))

        master_df = tracks_exploded.join(artists_df, tracks_exploded.artist_id == artists_df.id, "left") \
            .select(
                tracks_exploded.id.alias("track_id"),
                tracks_exploded.name.alias("track_name"),
                tracks_exploded.popularity.alias("track_popularity"),
                artists_df.id.alias("artist_id"),
                artists_df.name.alias("artist_name"),
                artists_df.followers,
                artists_df.genres,
                artists_df.popularity.alias("artist_popularity")
            )

        master_df = master_df.join(recommendation_df, master_df.artist_id == recommendation_df.id, "left") \
            .select(
                master_df.track_id,
                master_df.track_name,
                master_df.track_popularity,
                master_df.artist_id,
                master_df.artist_name,
                master_df.followers,
                master_df.genres,
                master_df.artist_popularity,
                recommendation_df.related_ids
            )

        stage2_dir = os.path.join(output_dir, "stage2")
        os.makedirs(stage2_dir, exist_ok=True)
        master_df.write.mode("overwrite").parquet(os.path.join(stage2_dir, "master_table"))

        logger.info("Stage 2 completed: Master table saved.")
    except Exception as e:
        logger.error(f"Error creating master table: {e}")
        raise


def create_query_table(output_dir, artists_df, recommendation_df, tracks_df):
    """Create optimized tables for querying (Stage 3)."""
    logger.info("Starting Stage 3: Creating query-optimized tables...")

    try:
        
        recommendation_exploded = recommendation_df.withColumn("related_id", F.explode("related_ids")) \
                                                    .select("id", "related_id")
        stage3_dir = os.path.join(output_dir, "stage3")
        os.makedirs(stage3_dir, exist_ok=True)

        recommendation_exploded.write.mode("overwrite").parquet(os.path.join(stage3_dir, "recommendation_exploded"))
        logger.info("Saved: recommendation_exploded")

        
        tracks_df = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"), T.ArrayType(T.StringType())))
        tracks_exploded = tracks_df.withColumn("artist_id", F.explode("id_artists_array")) \
                                   .select("id", "artist_id")
        tracks_exploded.write.mode("overwrite").parquet(os.path.join(stage3_dir, "artist_track"))
        logger.info("Saved: artist_track")

        
        tracks_metadata = tracks_df.select(
            "id", "name", "popularity", "duration_ms", "danceability", "energy", "tempo"
        )
        tracks_metadata.write.mode("overwrite").parquet(os.path.join(stage3_dir, "track_metadata"))
        logger.info("Saved: track_metadata")

        
        artists_metadata = artists_df.select("id", "name", "followers", "popularity")
        artists_metadata.write.mode("overwrite").parquet(os.path.join(stage3_dir, "artist_metadata"))
        logger.info("Saved: artist_metadata")

        logger.info("Stage 3 completed: Query-optimized tables saved.")

    except Exception as e:
        logger.error(f"Error in create_query_table: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Transform raw Spotify data into structured Parquet tables.")
    parser.add_argument("--input-dir", required=True, help="Directory containing raw input files (CSV, JSON)")
    parser.add_argument("--output-dir", required=True, help="Root directory to save transformed Parquet data")

    args = parser.parse_args()

    input_dir = args.input_dir
    output_dir = args.output_dir

   
    if not os.path.exists(input_dir):
        logger.error(f"Input directory does not exist: {input_dir}")
        sys.exit(1)

    
    try:
        os.makedirs(output_dir, exist_ok=True)
    except Exception as e:
        logger.error(f"Failed to create output directory {output_dir}: {e}")
        sys.exit(1)

    logger.info("Starting transformation pipeline...")
    start_time = time.time()

    try:
        spark = create_spark_session()
        artists_df, recommendation_df, tracks_df = load_and_clean(spark, input_dir, output_dir)
        create_master_table(output_dir, artists_df, recommendation_df, tracks_df)
        create_query_table(output_dir, artists_df, recommendation_df, tracks_df)

        duration = format_duration(time.time() - start_time)
        logger.info(f"Transformation pipeline completed successfully in {duration}")

    except Exception as e:
        logger.error(f"Transformation failed: {e}")
        sys.exit(1)
    finally:
        try:
            spark.stop()
            logger.debug("Spark session stopped.")
        except:
            pass


if __name__ == "__main__":
    main()