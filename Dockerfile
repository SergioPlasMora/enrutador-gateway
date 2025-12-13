FROM python:3.11-slim

WORKDIR /app

# Instalar dependencias del sistema para pyarrow
RUN apt-get update && apt-get install -y \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copiar requirements primero para cache de Docker
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copiar código de la aplicación
COPY app/ ./app/

# Exponer puertos
EXPOSE 8080 8765 8815

# Comando por defecto usando uvicorn CLI para configuración explícita
# --ws-ping-interval/--ws-ping-timeout: Set to 1 day (86400s) to effectively disable keepalive pings
# NOTE: Using 0 causes "keepalive ping timeout" errors - must use a large value instead
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080", "--ws-max-size", "209715200", "--timeout-keep-alive", "300", "--ws-ping-interval", "86400", "--ws-ping-timeout", "86400"]
