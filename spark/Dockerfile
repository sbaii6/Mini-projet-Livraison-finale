FROM apache/spark:3.5.3
USER root
RUN python3 -m pip install --no-cache-dir --upgrade pip \
 && python3 -m pip install --no-cache-dir great_expectations==0.18.19
RUN python3 -m pip install --no-cache-dir mlflow-skinny==2.17.2
