FROM python:3.13-slim

RUN groupadd --system app \
    && useradd --system --gid app app

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /var/lib/job-platform \
    && chown app:app /var/lib/job-platform

EXPOSE 8000

USER app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]