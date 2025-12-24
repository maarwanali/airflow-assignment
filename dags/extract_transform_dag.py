from airflow.sdk import dag, task, task_group, Asset, Variable
from airflow.providers.standard.sensors.filesystem import FileSensor
from datetime import datetime
import pandas as pd
from include.utils.helper import is_file_empty
from include.utils.data_clean import *

@dag(schedule='@daily', start_date=datetime(2025,12,20), catchup=False)
def extract_transform_dag():

    input_file = Variable.get('tiktok_reviews') 
    step1_path = Variable.get('step_1') 
    step2_path = Variable.get('step_2') 
    cleaned_path = Variable.get('cleaned_data')

    wait_for_file_task = FileSensor(task_id='wait_for_file',fs_conn_id='fs_default',
                                    filepath='tiktok_google_play_reviews.csv', 
                                    mode='reschedule')

    @task.branch
    def check_file_task():
        if  is_file_empty(input_file):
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
        def sort_records(filepath:str, outpath)->str:
            
            df = pd.read_csv(filepath)
            df = sort_records_by_created_date(df)
            df.to_csv(outpath, index=False)
            return outpath

        @task(outlets=[Asset('asset_final_df')])
        def text_clean(filepath:str,outpath:str)->str:
            df = pd.read_csv(filepath)
            df = clean_text_unnc_chars(df)
            df.to_csv(outpath,index=False)
            return outpath

        step1= handle_nulls(input_file, outpath=step1_path)
        step2 = sort_records(step1, outpath=step2_path)
        text_clean(step2, outpath=cleaned_path)


        

    wait_for_file_task >> check_file_task() >> [log_empty_file(), start_transformations()]
    
        

extract_transform_dag()
