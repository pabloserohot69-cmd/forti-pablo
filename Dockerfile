FROM python:3.12-slim
WORKDIR /app
COPY server.py index.html ./
ENV FORTI_DB=/tmp/forti.db
CMD ["python3","server.py"]
