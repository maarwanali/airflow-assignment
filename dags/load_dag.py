from airflow.sdk import dag, task, Asset
from airflow.providers.mongo.hooks import mongo
from pymongo import MongoClient
from datetime import datetime
import pandas as pd


@dag(schedule=[Asset('asset_final_df')], start_date=None)
def load_data_dag():
    

    @task 
    def load_to_mongodb(filepath:str):
        df = pd.read_csv(filepath)
        clint = MongoClient("mongodb://mongo:27017/")
        db = clint['review_db']
        collection = db["tiktok_reviews"]
        collection.insert_many(df.to_dict("records"))

    load_to_mongodb('/usr/local/airflow/include/data/cleaned.csv')



load_data_dag()
