

def is_file_empty()-> bool:
    filepath = 'include/data/tiktok_google_play_reviews.csv'
    try:
        with open(filepath, 'r') as f:
            lines = f.readlines()

        
    except FileNotFoundError as e:
        raise FileNotFoundError('file does not founded')
    
    non_empty_lines = [line.strip() for line in lines if line.strip()]

    if len(non_empty_lines) ==0 :
         return True
    
    return False