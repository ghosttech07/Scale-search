FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home app && mkdir /data && chown app /data
COPY common common
COPY coordinator coordinator
COPY worker worker
USER app
CMD ["uvicorn", "coordinator.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
