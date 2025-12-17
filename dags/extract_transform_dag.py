from airflow.sdk import dag, task, task_group, Asset
from airflow.providers.standard.sensors.filesystem import FileSensor
from datetime import datetime
import pandas as pd
from include.utils.helper import is_file_empty
from include.utils.data_clean import *

@dag(schedule=None, start_date=None, catchup=False)
def extract_transform_dag():

    wait_for_file_task = FileSensor(task_id='wait_for_file',fs_conn_id='fs_default',
                                    filepath='tiktok_google_play_reviews.csv', 
                                    mode='reschedule')

    @task.branch
    def check_file_task():
        if  is_file_empty():
            return 'log_empty_file'
        
        return 'process.handle_nulls'


    @task.bash
    def log_empty_file():
        return "echo 'File is Empty.. '"

    @task_group(group_id='process')
    def start_transformations():

        @task 
        def handle_nulls(filepath:str, outpath:str)->str:
            df = pd.read_csv(filepath)
            df = handle_nulls_value(df)
            df.to_csv(outpath, index=False)
            return outpath
        
        @task
        def sort_records(filpath:str, outpath)->str:
            
            df = pd.read_csv(filpath)
            df = sort_records_by_created_date(df)
            df.to_csv(outpath, index=False)
            return outpath

        @task(outlets=[Asset('asset_final_df')])
        def text_clean(filepath:str,outpath:str)->str:
            df = pd.read_csv(filepath)
            df = clean_text_unnc_chars(df)
            df.to_csv(outpath,index=False)
            return outpath

        step1= handle_nulls('/usr/local/airflow/include/data/tiktok_google_play_reviews.csv', outpath='/usr/local/airflow/include/data/step1.csv')
        step2 = sort_records(step1, outpath='/usr/local/airflow/include/data/step2.csv')
        step3 = text_clean(step2, outpath='/usr/local/airflow/include/data/cleaned.csv')


        

    wait_for_file_task >> check_file_task() >> [log_empty_file(), start_transformations()]
    
        

extract_transform_dag()
