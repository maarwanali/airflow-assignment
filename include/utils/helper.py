def is_file_empty(filepath) -> bool:
    try:
        with open(filepath, 'r') as f:
            lines = [line.strip() for line in f.readlines()]
            
    except FileNotFoundError:
        raise FileNotFoundError('file does not found')

    non_empty = [line for line in lines if line]

    if len(non_empty) == 0:
        return True

    if len(non_empty) == 1:
        return True

    return False
