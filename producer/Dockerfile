FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

# Data files are volume-mounted at /app/data at runtime
CMD ["python", "-u", "producer.py"]
