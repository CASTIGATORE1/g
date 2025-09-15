import os
import logging
import re
from confluent_kafka import Consumer, Producer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
import json
from datetime import datetime

# Configurazione logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# Variabili d'ambiente
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
RAW_TOPIC_PREFIX = os.getenv('RAW_TOPIC_PREFIX', 'cdc.produzione')
CLEAN_TOPIC_PREFIX = os.getenv('CLEAN_TOPIC_PREFIX', 'cdc.produzione.cleaned')

# --- DEFINIZIONE ESPLICITA DELLO SCHEMA AVRO PER I DATI PULITI ---
# Questo schema è un esempio GENERICO per contenere dati da diverse tabelle.
# In un'applicazione reale, è FORTEMENTE RACCOMANDATO definire schemi Avro SPECIFICI
# per ogni entità pulita (es. CleanedCliente, CleanedProdotto, CleanedOrdine).
# La funzione clean_and_validate_data dovrà produrre dati conformi a questi schemi.
CLEANED_DATA_AVRO_SCHEMA_STR = """
{
  "type": "record",
  "name": "CleanedRecord",
  "fields": [
    {"name": "id", "type": ["null", "int"], "default": null},
    {"name": "data", "type": ["null", {"type": "map", "values": ["null", "string", "int", "float", "boolean"]}], "default": null},
    {"name": "op", "type": ["null", "string"], "default": null},
    {"name": "source", "type": ["null", {"type": "map", "values": "string"}], "default": null},
    {"name": "validation_errors", "type": {"type": "array", "items": "string"}, "default": []}
  ]
}
"""
CLEANED_DATA_AVRO_SCHEMA = json.loads(CLEANED_DATA_AVRO_SCHEMA_STR)
# --- FINE DEFINIZIONE ESPLICITA DELLO SCHEMA AVRO ---


# --- Funzioni di Pulizia e Validazione Specifiche per Tabella ---
def clean_cliente_data(record, errors):
    """Logica di pulizia e validazione per la tabella 'clienti'."""
    cleaned = record.copy() # Lavora su una copia
    
    # Esempio: Pulizia email
    if 'email' in cleaned and cleaned['email'] is not None:
        cleaned['email'] = cleaned['email'].strip().lower()
        if not re.match(r"[^@]+@[^@]+\.[^@]+", cleaned['email']):
            errors.append(f"Email non valida per cliente {cleaned.get('id_cliente')}: {record['email']}")
            cleaned['email'] = None # O un valore di default valido
    
    # Esempio: Formattazione partita_iva
    if 'partita_iva' in cleaned and cleaned['partita_iva'] is not None:
        cleaned['partita_iva'] = cleaned['partita_iva'].strip().upper()
        # Aggiungi qui logica di validazione specifica per la partita_iva

    return cleaned, errors

def clean_prodotto_data(record, errors):
    """Logica di pulizia e validazione per la tabella 'prodotti'."""
    cleaned = record.copy()
    
    # Esempio: Pulizia prezzo (NUMERIC(10,2))
    if 'prezzo' in cleaned and cleaned['prezzo'] is not None:
        try:
            cleaned['prezzo'] = float(cleaned['prezzo'])
            if cleaned['prezzo'] < 0:
                errors.append(f"Prezzo negativo per prodotto {cleaned.get('id_prodotto')}: {record['prezzo']}")
                cleaned['prezzo'] = abs(cleaned['prezzo'])
        except (ValueError, TypeError):
            errors.append(f"Prezzo non valido per prodotto {cleaned.get('id_prodotto')}: {record['prezzo']}")
            cleaned['prezzo'] = 0.0
            
    # Esempio: Normalizzazione categoria
    if 'categoria' in cleaned and cleaned['categoria'] is not None:
        cleaned['categoria'] = cleaned['categoria'].strip().capitalize()

    return cleaned, errors

def clean_ordine_data(record, errors):
    """Logica di pulizia e validazione per la tabella 'ordini'."""
    cleaned = record.copy()
    
    # Esempio: Formattazione data_ordine (TIMESTAMP)
    if 'data_ordine' in cleaned and cleaned['data_ordine'] is not None:
        try:
            # Debezium per TIMESTAMP spesso lo invia come long (epoch milliseconds) o stringa ISO
            # Se è un long, converti in stringa ISO 8601
            if isinstance(cleaned['data_ordine'], (int, float)):
                cleaned['data_ordine'] = datetime.fromtimestamp(cleaned['data_ordine'] / 1000).isoformat()
            # Se è già una stringa, prova a validarla
            elif isinstance(cleaned['data_ordine'], str):
                datetime.fromisoformat(cleaned['data_ordine']) # Tenta di parsare per validare
            else:
                raise ValueError("Formato data_ordine sconosciuto")
        except (ValueError, TypeError):
            errors.append(f"Formato data_ordine non valido per ordine {cleaned.get('id_ordine')}: {record['data_ordine']}")
            cleaned['data_ordine'] = None
    
    # Esempio: Normalizzazione stato
    if 'stato' in cleaned and cleaned['stato'] is not None:
        cleaned['stato'] = cleaned['stato'].strip().lower() # es. "in lavorazione", "spedito"

    return cleaned, errors

def clean_ordini_prodotti_data(record, errors):
    """Logica di pulizia e validazione per la tabella 'ordini_prodotti'."""
    cleaned = record.copy()
    
    # Esempio: Validazione quantita
    if 'quantita' in cleaned and cleaned['quantita'] is not None:
        try:
            cleaned['quantita'] = int(cleaned['quantita'])
            if cleaned['quantita'] <= 0:
                errors.append(f"Quantità non valida per ordine_prodotto ({cleaned.get('id_ordine')},{cleaned.get('id_prodotto')}): {record['quantita']}")
                cleaned['quantita'] = 1 # Default a 1
        except (ValueError, TypeError):
            errors.append(f"Quantità non numerica per ordine_prodotto ({cleaned.get('id_ordine')},{cleaned.get('id_prodotto')}): {record['quantita']}")
            cleaned['quantita'] = 1

    return cleaned, errors


# --- Funzione di Routing per la Pulizia e Validazione ---
def clean_and_validate_data_router(debezium_payload, raw_topic_name):
    """
    Router per la pulizia e validazione dei dati in base al topic/tabella.
    """
    errors = []
    
    op = debezium_payload.get('op') 
    if op == 'd': 
        record = debezium_payload.get('before')
    else: 
        record = debezium_payload.get('after')

    if not record:
        errors.append(f"Record data (before/after) is missing for operation '{op}'.")
        return None, errors

    # Determina il nome della tabella dal topic (es. cdc.produzione.public.clienti -> clienti)
    table_name = raw_topic_name.split('.')[-1]
    
    cleaned_record = {}
    if table_name == 'clienti':
        cleaned_record, errors = clean_cliente_data(record, errors)
        cleaned_record['id'] = cleaned_record.get('id_cliente') # Mappa a 'id' per lo schema generico
    elif table_name == 'prodotti':
        cleaned_record, errors = clean_prodotto_data(record, errors)
        cleaned_record['id'] = cleaned_record.get('id_prodotto') # Mappa a 'id' per lo schema generico
    elif table_name == 'ordini':
        cleaned_record, errors = clean_ordine_data(record, errors)
        cleaned_record['id'] = cleaned_record.get('id_ordine') # Mappa a 'id' per lo schema generico
    elif table_name == 'ordini_prodotti':
        cleaned_record, errors = clean_ordini_prodotti_data(record, errors)
        # Per ordini_prodotti, la chiave primaria è composita, quindi 'id' potrebbe non essere un singolo campo.
        # Potresti voler concatenare gli ID o gestire diversamente. Per ora, usiamo id_ordine.
        cleaned_record['id'] = cleaned_record.get('id_ordine')
    else:
        errors.append(f"Tabella '{table_name}' non riconosciuta per la pulizia.")
        cleaned_record = record.copy() # Se non riconosciuta, copia i dati raw

    # Aggiungi i metadati di Debezium e gli errori di validazione al record pulito
    # Questi campi devono essere definiti nello CLEANED_DATA_AVRO_SCHEMA
    final_cleaned_data = {
        "id": cleaned_record.get('id'), # L'ID principale del record
        "data": cleaned_record, # Contiene tutti i campi specifici della tabella
        "op": op,
        "source": debezium_payload.get('source'),
        "validation_errors": errors
    }

    return final_cleaned_data, errors


# --- Funzione Principale del Transformer ---
def main():
    log.info(f"Avvio del Transformer Service. Leggerà da '{RAW_TOPIC_PREFIX}.*' e scriverà in '{CLEAN_TOPIC_PREFIX}.*'")

    # Configurazione del client Schema Registry
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    log.info(f"SchemaRegistryClient inizializzato per URL: {SCHEMA_REGISTRY_URL}")

    # Configurazione del Consumer per leggere i dati RAW da Debezium
    consumer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'debezium_transformer_group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'key.deserializer': AvroDeserializer(schema_registry_client),
        'value.deserializer': AvroDeserializer(schema_registry_client)
    }
    consumer = Consumer(consumer_conf)
    log.info(f"Consumer Transformer inizializzato per Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

    # Configurazione del Producer per scrivere i dati PULITI
    producer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'transformer-producer'
    }
    producer = Producer(producer_conf)
    log.info(f"Producer Transformer inizializzato per Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

    # Inizializza l'AvroSerializer per i dati puliti con lo schema esplicito
    clean_avro_serializer = AvroSerializer(schema_registry_client, json.dumps(CLEANED_DATA_AVRO_SCHEMA))
    log.info("AvroSerializer per dati puliti inizializzato con schema esplicito.")

    # Iscrizione a tutti i topic RAW prodotti da Debezium
    consumer.subscribe([f'^{re.escape(RAW_TOPIC_PREFIX)}\\..*'])
    log.info(f"Transformer iscritto ai topic RAW: ^{re.escape(RAW_TOPIC_PREFIX)}\\..*")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    log.info(f"Raggiunta la fine della partizione {msg.partition()} del topic {msg.topic()}")
                elif msg.error():
                    log.error(f"Errore del consumer transformer: {msg.error()}")
                continue

            try:
                message_key = msg.key()
                message_value = msg.value() # Questo è il payload Avro di Debezium

                log.info(f"--- RAW Messaggio ricevuto da {msg.topic()} [{msg.partition()}] @ offset {msg.offset()} ---")
                log.debug(f"  Chiave RAW: {message_key}")
                log.debug(f"  Valore RAW: {message_value}")

                # Esegui la pulizia e validazione tramite il router
                cleaned_data, validation_errors = clean_and_validate_data_router(message_value, msg.topic())

                if validation_errors:
                    log.warning(f"Errori di validazione per record da {msg.topic()}: {validation_errors}. Record scartato dal flusso pulito.")
                    # In un ambiente di produzione, qui invieresti il messaggio RAW originale
                    # (o una versione arricchita con gli errori) a un topic DLQ.
                    consumer.commit(message=msg)
                    continue
                
                if cleaned_data:
                    raw_topic_suffix = msg.topic()[len(RAW_TOPIC_PREFIX):]
                    clean_topic_name = f"{CLEAN_TOPIC_PREFIX}{raw_topic_suffix}"

                    producer.produce(
                        topic=clean_topic_name,
                        key=message_key,
                        value=clean_avro_serializer(cleaned_data, None),
                        callback=lambda err, msg: log.info(f"Clean message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}") if err is None else log.error(f"Clean message delivery failed: {err}")
                    )
                    producer.flush(timeout=1)

                    log.info(f"  Dati Puliti pubblicati in {clean_topic_name}: {cleaned_data}")
                else:
                    log.warning(f"Record scartato dopo pulizia/validazione (cleaned_data è None o vuoto): {debezium_payload}")

                consumer.commit(message=msg)
            except Exception as e:
                log.error(f"Errore grave durante l'elaborazione del messaggio nel transformer: {e}", exc_info=True)
                pass

    except KeyboardInterrupt:
        log.info("Interruzione da tastiera rilevata.")
    finally:
        log.info("Chiusura consumer e producer del transformer.")
        consumer.close()
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
