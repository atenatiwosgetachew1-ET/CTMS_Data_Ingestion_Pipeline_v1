FROM python:3.12-slim
WORKDIR /ctms
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY ctms_producer/ ctms_producer/
COPY spec/topics.json spec/topics.json
COPY benchmarks/recovery.py benchmarks/recovery.py
ENTRYPOINT ["python", "-m", "benchmarks.recovery"]
