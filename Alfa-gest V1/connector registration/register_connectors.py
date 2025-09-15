import os
import sys
import json
import logging
import requests
from string import Template
import time # Aggiunto per un piccolo ritardo

# Configurazione logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger('register_connectors')

# Percorso del file di configurazione clienti (preso da variabile d'ambiente)
CONFIG_FILE = os.getenv('CONNECTOR_CONFIG', 'clients_config.json')
# Endpoint Kafka Connect (preso da variabile d'ambiente)
CONNECT_URL = os.getenv('KCONNECT_URL', 'http://localhost:8083/connectors')

# Template di configurazione del connettore Debezium PostgreSQL
CONNECTOR_TEMPLATE = Template(json.dumps({
    "name": "${connector_name}",
    "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "plugin.name": "pgoutput",
        "database.hostname": "${db_host}",
        "database.port": "${db_port}",
        "database.user": "${db_user}",
        "database.password": "${db_password}",
        "database.dbname": "${db_name}",
        "database.server.name": "${server_name}",
        "table.include.list": "${tables}",
        "slot.name": "${slot_name}",
        "publication.name": "${pub_name}",
        "tombstones.on.delete": "false",
        "transforms": "unwrap",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "key.converter": "io.confluent.connect.avro.AvroConverter",
        "key.converter.schema.registry.url": "${schema_registry}",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "value.converter.schema.registry.url": "${schema_registry}",
        "snapshot.mode": "initial", # Aggiunto per coerenza con la configurazione precedente
        "heartbeat.interval.ms": "5000" # Aggiunto per coerenza
    }
}))


def load_clients_config(path):
    if not os.path.exists(path):
        logger.error(f"Config file not found: {path}")
        sys.exit(1)
    with open(path, 'r') as f:
        return json.load(f)


def register_connector(client):
    # Costruisci parametri
    cid = client['id']
    db = client['database']
    tables = ",".join(db['tables'])
    props = {
        'connector_name': f"debezium-{cid}",
        'db_host': db['host'],
        'db_port': db.get('port', '5432'),
        'db_user': db['user'],
        'db_password': db['password'],
        'db_name': db['name'],
        'server_name': f"cdc.{cid}",
        'tables': tables,
        'slot_name': f"debezium_slot_{cid}",
        'pub_name': f"debezium_pub_{cid}",
        'schema_registry': client.get('schema_registry', 'http://schema-registry:8081')
    }
    payload = CONNECTOR_TEMPLATE.substitute(props)
    
    logger.info(f"Tentativo di registrazione/aggiornamento connector {props['connector_name']}...")
    
    # Invio POST (per creare)
    try:
        resp = requests.post(CONNECT_URL, headers={'Content-Type': 'application/json'}, data=payload, timeout=10) # Aggiunto timeout
        if resp.status_code in (200, 201):
            logger.info(f"Connector {props['connector_name']} creato con successo.")
        elif resp.status_code == 409: # Conflict, connettore già esistente
            logger.warning(f"Connector {props['connector_name']} esistente (status 409). Tentativo di aggiornamento (PUT).")
            # Aggiorniamo (PUT)
            resp2 = requests.put(f"{CONNECT_URL}/{props['connector_name']}/config", headers={'Content-Type': 'application/json'}, data=json.dumps(json.loads(payload)['config']), timeout=10) # Aggiunto timeout
            if resp2.ok:
                logger.info(f"Connector {props['connector_name']} aggiornato con successo.")
            else:
                logger.error(f"Errore durante l'aggiornamento del connector {props['connector_name']}: Status {resp2.status_code} - {resp2.text}")
                sys.exit(1) # Esci in caso di errore critico
        else:
            logger.error(f"Errore inatteso durante la creazione del connector {props['connector_name']}: Status {resp.status_code} - {resp.text}")
            sys.exit(1) # Esci in caso di errore critico
    except requests.exceptions.ConnectionError as e:
        logger.error(f"Errore di connessione a Kafka Connect ({CONNECT_URL}): {e}. Assicurati che il servizio 'connect' sia avviato e raggiungibile.")
        sys.exit(1) # Esci in caso di errore di connessione
    except requests.exceptions.Timeout:
        logger.error(f"Timeout durante la connessione a Kafka Connect ({CONNECT_URL}). Il servizio potrebbe essere lento a rispondere.")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Errore generico durante la registrazione del connector {props['connector_name']}: {e}")
        sys.exit(1)


def main():
    # Aggiungi un piccolo ritardo per dare tempo a Kafka Connect di avviarsi completamente
    # Anche se depends_on è usato, un ritardo qui può aiutare con l'API REST
    logger.info("Attesa di 15 secondi per assicurare l'avvio di Kafka Connect API...")
    time.sleep(15) 
    
    logger.info(f"Caricamento configurazione da: {CONFIG_FILE}")
    clients = load_clients_config(CONFIG_FILE)
    for client in clients:
        logger.info(f"Avvio registrazione per cliente: {client['id']}")
        register_connector(client)
    logger.info("Processo di registrazione connettori completato.")


if __name__ == '__main__':
    main()