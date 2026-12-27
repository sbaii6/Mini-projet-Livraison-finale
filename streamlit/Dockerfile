FROM apache/spark:3.5.3
USER root
RUN python3 -m pip install --no-cache-dir --upgrade pip \
 && python3 -m pip install --no-cache-dir streamlit==1.40.1 psycopg2-binary==2.9.9
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=python3
WORKDIR /srv/app
COPY app.py .
