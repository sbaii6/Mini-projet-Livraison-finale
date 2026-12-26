@echo off
findstr SUPERSET_SECRET_KEY .env >nul || python -c "import secrets; open('.env','a').write(chr(10)+'SUPERSET_SECRET_KEY='+secrets.token_hex(32)+chr(10))"
docker compose up -d --no-deps superset
docker compose exec superset superset db upgrade
docker compose exec superset superset fab create-admin --username admin --firstname Admin --lastname Projet --email admin@example.com
docker compose exec superset superset init
echo TERMINE : ouvrez http://localhost:8088
