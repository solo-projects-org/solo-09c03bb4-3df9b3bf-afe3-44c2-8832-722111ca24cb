FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY roadkey ./roadkey
COPY templates ./templates
COPY static ./static
COPY samples ./samples
COPY wsgi.py .

RUN mkdir -p /data && useradd -m appuser && chown -R appuser:appuser /app /data
USER appuser

EXPOSE 5000
CMD ["python", "-m", "flask", "--app", "wsgi:app", "run", "--host", "0.0.0.0", "--port", "5000"]
