FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PORT=8000
CMD ["sh","-c","gunicorn -w 4 --threads 8 -b 0.0.0.0:${PORT} app:app"]
