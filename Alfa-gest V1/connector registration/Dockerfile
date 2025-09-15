# Usa un'immagine Python ufficiale come base
FROM python:3.11-slim

# Imposta la directory di lavoro nel container
WORKDIR /app

# Copia prima il file delle dipendenze per sfruttare la cache di Docker
COPY requirements.txt .

# Installa le dipendenze
RUN pip install --no-cache-dir -r requirements.txt

# Copia lo script di registrazione e il file di configurazione dei clienti
COPY register_connectors.py .
COPY clients_config.json . # Copia il file di configurazione dei clienti

# Il comando per avviare l'applicazione quando il container parte
CMD ["python", "register_connectors.py"]