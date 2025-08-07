#!/usr/bin/env python3


import os
import requests
import zipfile
import sys
import os
from kaggle.api.kaggle_api_extended import KaggleApi

def download_zip_file(dataset_name, destination):
    api = KaggleApi()
    api.authenticate()

    os.makedirs(destination, exist_ok=True)

    api.dataset_download_files(dataset_name, path=destination, quiet=False)

    
    slug = dataset_name.split('/')[-1]
    zip_path = os.path.join(destination, f"{slug}.zip")

    return zip_path







def extract_zip_file(zip_path, extract_to):
    with zipfile.ZipFile(zip_path, 'r') as zip_file:
        zip_file.extractall(extract_to)
    print(f"Extracted files to {extract_to}")
    print("removing zip file ")
    os.remove(zip_path)



def fix_json_dict(output_dir):
    import json
    file_path = os.path.join(output_dir, "dict_artists.json")
    with open(file_path, 'r', encoding='utf-8') as file:
        data = json.load(file)
    
    with open(os.path.join(output_dir, "dict_artists_fixed.json"), 'w', encoding='utf-8') as f_out:
        for key, value in data.items():
            record = {"id": key, "related_ids": value}
            json.dump(record, f_out, ensure_ascii=False)
            f_out.write('\n')
        print(f"File {file_path} fixed and saved as dict_artists_fixed.json")
    print("removing old file")
    os.remove(file_path)





if __name__ == "__main__":
    if len(sys.argv)<2:
        print("Extraction path is required")
        print("Usage: python execute.py <extraction_path>")
    else:
        try:
            print("Starting extraction process...")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "yamaerenay/spotify-dataset-19212020-600k-tracks"

            zip_filename = download_zip_file(KAGGLE_URL, EXTRACT_PATH)
            print(f"Downloaded zip file to {zip_filename}")
            extract_zip_file(zip_filename, EXTRACT_PATH)
            fix_json_dict(EXTRACT_PATH)
            print("Extraction process completed successfully.")
        except Exception as e:
            print(f"An error occurred: {e}")
            raise
        