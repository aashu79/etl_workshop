#!/usr/bin/env python3

import argparse
import sys
import os
import time


sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utility.utility import setup_logger, format_duration


logger = setup_logger("extract_logger", "extract.log")

from kaggle.api.kaggle_api_extended import KaggleApi
import zipfile
import json


def download_zip_file(dataset_name, destination):
    """Download dataset from Kaggle."""
    try:
        logger.info(f"Authenticating with Kaggle API...")
        api = KaggleApi()
        api.authenticate()
        logger.info("Kaggle API authentication successful.")

        os.makedirs(destination, exist_ok=True)
        logger.info(f"Downloading dataset: {dataset_name} to {destination}")

        api.dataset_download_files(dataset_name, path=destination, quiet=False)

        slug = dataset_name.split('/')[-1]
        zip_path = os.path.join(destination, f"{slug}.zip")

        if not os.path.exists(zip_path):
            logger.error(f"Expected zip file not found: {zip_path}")
            raise FileNotFoundError(f"Zip file missing after download: {zip_path}")

        logger.info(f"Downloaded zip file to {zip_path}")
        return zip_path

    except Exception as e:
        logger.error(f"Error downloading dataset: {e}")
        raise


def extract_zip_file(zip_path, extract_to):
    """Extract zip file and remove original."""
    try:
        logger.info(f"Extracting {zip_path} to {extract_to}")
        with zipfile.ZipFile(zip_path, 'r') as zip_file:
            zip_file.extractall(extract_to)
        logger.info(f"Successfully extracted files to {extract_to}")

        # Remove zip file
        os.remove(zip_path)
        logger.debug(f"Removed zip file: {zip_path}")

    except Exception as e:
        logger.error(f"Error extracting zip file {zip_path}: {e}")
        raise


def fix_json_dict(output_dir):
    """Fix dict_artists.json by converting it to line-delimited JSON."""
    try:
        file_path = os.path.join(output_dir, "dict_artists.json")
        output_file = os.path.join(output_dir, "dict_artists_fixed.json")

        if not os.path.exists(file_path):
            logger.warning(f"File not found: {file_path}, skipping fix.")
            return

        logger.info(f"Fixing JSON structure in {file_path}")

        with open(file_path, 'r', encoding='utf-8') as file:
            data = json.load(file)

        with open(output_file, 'w', encoding='utf-8') as f_out:
            for key, value in data.items():
                record = {"id": key, "related_ids": value}
                json.dump(record, f_out, ensure_ascii=False)
                f_out.write('\n')

        logger.info(f"Fixed JSON saved as {output_file}")

        # Remove old file
        os.remove(file_path)
        logger.debug(f"Removed original file: {file_path}")

    except Exception as e:
        logger.error(f"Error fixing JSON file: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Download and extract Spotify dataset from Kaggle")
    parser.add_argument("--output-dir", required=True, help="Directory to download and extract data into")
    parser.add_argument("--dataset", default="yamaerenay/spotify-dataset-19212020-600k-tracks",
                        help="Kaggle dataset identifier (optional)")

    args = parser.parse_args()

    output_dir = args.output_dir
    dataset_name = args.dataset

    
    if not os.path.exists(output_dir):
        try:
            os.makedirs(output_dir, exist_ok=True)
            logger.info(f"Created output directory: {output_dir}")
        except Exception as e:
            logger.error(f"Failed to create output directory {output_dir}: {e}")
            sys.exit(1)

    logger.info("Starting extraction process...")
    start_time = time.time()

    try:
        zip_path = download_zip_file(dataset_name, output_dir)
        extract_zip_file(zip_path, output_dir)
        fix_json_dict(output_dir)

        duration = format_duration(time.time() - start_time)
        logger.info(f"Extraction process completed successfully in {duration}")

    except Exception as e:
        logger.error(f"Extraction process failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()