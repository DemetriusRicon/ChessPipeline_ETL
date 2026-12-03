import sys
from pathlib import Path

# Mesmo sys.path do Airflow, onde /opt/airflow/src é a raiz dos imports.
PASTA_SRC = Path(__file__).resolve().parents[1] / "src"
if str(PASTA_SRC) not in sys.path:
    sys.path.insert(0, str(PASTA_SRC))
