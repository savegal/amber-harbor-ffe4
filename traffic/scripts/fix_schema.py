import os, sys
sys.path.append(os.path.dirname(os.path.dirname(__file__)))
from db import ensure_schema
ensure_schema()
print('[ok] schema ensured at data.db')
