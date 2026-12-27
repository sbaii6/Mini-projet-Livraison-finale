@echo off
docker compose up -d --build --no-deps postgres streamlit
echo Ouvrez http://127.0.0.1:8501
