"""Configuração do Airflow UI (montada em /opt/airflow/webserver_config.py)."""
from flask_appbuilder.const import AUTH_DB

AUTH_TYPE = AUTH_DB
WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = None

# Nome próprio do cookie: evita conflito de sessão com outras apps em localhost
# (Superset e o outro Airflow usam o padrão "session").
SESSION_COOKIE_NAME = "chess_airflow_session"
