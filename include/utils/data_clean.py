import pandas as pd

def handle_nulls_value(df: pd.DataFrame) -> pd.DataFrame:
    return df.fillna('-')

def sort_records_by_created_date(df: pd.DataFrame) -> pd.DataFrame:
    df['at'] = pd.to_datetime(df['at'])
    return df.sort_values(by='at')

def clean_text_unnc_chars(df: pd.DataFrame) -> pd.DataFrame:
    df['content'] = df['content'].str.replace(r'[^\w\s.,!?]', '', regex=True)
    return df
