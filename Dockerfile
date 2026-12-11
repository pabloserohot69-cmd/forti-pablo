FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py index.html ./
# Sin DATABASE_URL se usa SQLite en /tmp (temporal, solo pruebas).
# En producción DATABASE_URL (Neon Postgres) se pone en Render > Environment,
# nunca en el repo.
ENV FORTI_DB=/tmp/forti.db
CMD ["python3","server.py"]
