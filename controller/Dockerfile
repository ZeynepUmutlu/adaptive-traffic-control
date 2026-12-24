# Esik tabanli karar servisi: trafik-metrikleri -> sinyal-komutlari
FROM python:3.12-slim

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYTHONUNBUFFERED=1
WORKDIR /app
CMD ["python", "controller/controller.py"]
