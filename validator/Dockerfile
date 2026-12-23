FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir pymysql==1.1.1 cryptography==44.0.1 rich==13.9.4

COPY validate.py /app/validate.py
COPY tui.py /app/tui.py
COPY setup_db.py /app/setup_db.py

ENV PYTHONUNBUFFERED=1
ENV TERM=xterm-256color

ENTRYPOINT ["python", "/app/tui.py"]
