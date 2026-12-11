FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py index.html monstruito.webp ./
# Sin DATABASE_URL se usa SQLite en /tmp (temporal, solo pruebas).
# En producción DATABASE_URL (Neon) y S3_* (R2/B2, fotos) se ponen en
# Render > Environment, nunca en el repo. Sin S3_* las fotos van en la DB.
ENV FORTI_DB=/tmp/forti.db
CMD ["python3","server.py"]
