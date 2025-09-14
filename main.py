import pandas as pd
import datetime
import logging
import os
import urllib.parse
from sqlalchemy import create_engine
import yaml
import glob

timestamp = datetime.datetime.now().strftime("%Y_%m_%d_%H_%M")
logging.basicConfig(
    filename="etl_pipeline.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

def load_config():
    with open("config.yaml", "r") as file:
        return yaml.safe_load(file)

def get_engine():
    try:
        config = load_config()["database"]
        password = urllib.parse.quote(config["password"])
        engine = create_engine(
            f"mysql+mysqlconnector://{config['user']}:{password}@{config['host']}:{config['port']}/{config['dbname']}"
        )
        logging.info("******* Pipeline Started *******")
        return engine
    except Exception as e:
        logging.error(f"Database connection failed: {e}")
        raise

def load_bronze(engine):
    try:
        query = "SELECT * FROM employee"
        with engine.connect() as connection: 
            bronze_df = pd.read_sql(query, connection)
        logging.info("Bronze data loaded from database and connection closed.")
        return bronze_df
    except Exception as e:
        logging.error(f"Failed to load Bronze data: {e}")
        raise

def save_bronze_csv(df):
    os.makedirs("bronze", exist_ok=True)
    file_path = f"bronze/employee_bronze_{timestamp}.csv"
    df.to_csv(file_path, index=False)
    logging.info(f"Saved Bronze CSV: {file_path}")
    return file_path

def get_latest_bronze_file():
    files = glob.glob("bronze/*.csv")
    if not files:
        raise FileNotFoundError("No Bronze CSV files found in bronze folder.")
    latest_file = max(files, key=os.path.getctime)
    logging.info(f"Latest Bronze file loaded: {latest_file}")
    return latest_file

def transform_silver():
    try:
        latest_bronze = get_latest_bronze_file()
        bronze_df = pd.read_csv(latest_bronze)       
        bronze_df["salary_hike"] = bronze_df.apply(
            lambda row: row["salary"] * 1.05 if row["employee_id"] % 2 == 0 else row["salary"],
            axis=1
        )
        
        first_half = bronze_df.iloc[0:5]
        second_half = bronze_df.iloc[5:10]        
        os.makedirs("silver", exist_ok=True)
        part1_path = f"silver/employee_part1_{timestamp}.json"
        part2_path = f"silver/employee_part2_{timestamp}.json"
        first_half.to_json(part1_path, orient="records", indent=4)
        second_half.to_json(part2_path, orient="records", indent=4)
        logging.info("Silver transformation applied (split + salary hike).")
        return [part1_path, part2_path]
    except Exception as e:
        logging.error(f"Silver transformation failed: {e}")
        raise

def get_latest_silver_files():
    files = glob.glob("silver/*.json")
    if len(files) < 2:
        raise FileNotFoundError("Not enough Silver JSON files found in silver folder.")
    
    latest_files = sorted(files, key=os.path.getctime, reverse=True)[:2]
    logging.info(f"Latest Silver files loaded: {latest_files}")
    return latest_files

def transform_gold():
    try:
        silver_files = get_latest_silver_files()      
        dfs = [pd.read_json(file) for file in silver_files]
        gold_df = pd.concat(dfs, ignore_index=True)        
        gold_df["full_name"] = gold_df["full_name"].str.upper()        
        os.makedirs("gold", exist_ok=True)
        gold_path = f"gold/employee_gold_{timestamp}.csv"
        gold_df.to_csv(gold_path, index=False)
        logging.info(f"Gold transformation applied and saved: {gold_path}")
        return gold_df
    except Exception as e:
        logging.error(f"Gold transformation failed: {e}")
        raise

def run_pipeline():
    try:
        engine = get_engine()        
        bronze_df = load_bronze(engine)
        save_bronze_csv(bronze_df)       
        transform_silver()       
        transform_gold()
        logging.info("Pipeline executed successfully ✅")
    except Exception as e:
        logging.error(f"Pipeline execution failed: {e}")

if __name__ == "__main__":
    run_pipeline()
