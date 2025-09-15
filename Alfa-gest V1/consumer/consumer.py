import os
import logging
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
import re
import json
import psycopg2 # Importa la libreria per PostgreSQL

# Configurazione logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger(__name__)

# Variabili d'ambiente per Kafka e Schema Registry
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
CONSUMER_TOPIC_PREFIX = os.getenv('CONSUMER_TOPIC_PREFIX', 'cdc.produzione.cleaned') 

# Variabili d'ambiente per la connessione al Data Warehouse (PostgreSQL)
DB_HOST = os.getenv('DB_HOST', 'localhost') # Se il DW è esterno, sarà l'IP/hostname del DW
DB_PORT = os.getenv('DB_PORT', '5432')
DB_NAME = os.getenv('DB_NAME', 'your_dw_database') # <--- NOME DEL TUO DW
DB_USER = os.getenv('DB_USER', 'your_dw_user')     # <--- UTENTE DEL TUO DW
DB_PASSWORD = os.getenv('DB_PASSWORD', 'your_dw_password') # <--- PASSWORD DEL TUO DW

def get_db_connection():
    """Stabilisce una connessione al database PostgreSQL."""
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
        conn.autocommit = False # Gestiamo le transazioni manualmente
        log.info("Connessione al database PostgreSQL stabilita con successo.")
        return conn
    except Exception as e:
        log.error(f"Errore durante la connessione al database PostgreSQL: {e}")
        return None

def load_data_into_dw(conn, cleaned_data_payload, table_name):
    """
    Carica i dati puliti nel Data Warehouse in base al nome della tabella.
    """
    if not conn:
        log.error("Connessione al database non disponibile. Impossibile caricare i dati.")
        return False

    cursor = conn.cursor()
    op = cleaned_data_payload.get('op')
    source_info = cleaned_data_payload.get('source', {})
    
    # Il campo 'data' contiene i dati specifici della tabella (es. id_cliente, nome, email)
    record_data = cleaned_data_payload.get('data', {})

    try:
        # --- Logica di Caricamento per ogni Tabella ---
        # Questa sezione DEVE corrispondere allo schema delle tue tabelle nel Data Warehouse.
        # Assicurati che i nomi delle colonne e i tipi di dati siano corretti.

        if table_name == "clienti":
            columns = ['id_cliente', 'nome', 'email', 'partita_iva', 'data_creazione']
            values = [record_data.get(col) for col in columns]
            insert_sql = f"INSERT INTO public.clienti ({', '.join(columns)}) VALUES ({', '.join(['%s']*len(columns))}) ON CONFLICT (id_cliente) DO UPDATE SET nome = EXCLUDED.nome, email = EXCLUDED.email, partita_iva = EXCLUDED.partita_iva, data_creazione = EXCLUDED.data_creazione;"
            delete_sql = "DELETE FROM public.clienti WHERE id_cliente = %s;"
            pk_value = record_data.get('id_cliente')

        elif table_name == "prodotti":
            columns = ['id_prodotto', 'nome', 'categoria', 'prezzo', 'disponibile']
            values = [record_data.get(col) for col in columns]
            insert_sql = f"INSERT INTO public.prodotti ({', '.join(columns)}) VALUES ({', '.join(['%s']*len(columns))}) ON CONFLICT (id_prodotto) DO UPDATE SET nome = EXCLUDED.nome, categoria = EXCLUDED.categoria, prezzo = EXCLUDED.prezzo, disponibile = EXCLUDED.disponibile;"
            delete_sql = "DELETE FROM public.prodotti WHERE id_prodotto = %s;"
            pk_value = record_data.get('id_prodotto')

        elif table_name == "ordini":
            columns = ['id_ordine', 'id_cliente', 'data_ordine', 'stato']
            values = [record_data.get(col) for col in columns]
            insert_sql = f"INSERT INTO public.ordini ({', '.join(columns)}) VALUES ({', '.join(['%s']*len(columns))}) ON CONFLICT (id_ordine) DO UPDATE SET id_cliente = EXCLUDED.id_cliente, data_ordine = EXCLUDED.data_ordine, stato = EXCLUDED.stato;"
            delete_sql = "DELETE FROM public.ordini WHERE id_ordine = %s;"
            pk_value = record_data.get('id_ordine')

        elif table_name == "ordini_prodotti":
            columns = ['id_ordine', 'id_prodotto', 'quantita']
            values = [record_data.get(col) for col in columns]
            # La chiave primaria è composita (id_ordine, id_prodotto)
            insert_sql = f"INSERT INTO public.ordini_prodotti ({', '.join(columns)}) VALUES ({', '.join(['%s']*len(columns))}) ON CONFLICT (id_ordine, id_prodotto) DO UPDATE SET quantita = EXCLUDED.quantita;"
            delete_sql = "DELETE FROM public.ordini_prodotti WHERE id_ordine = %s AND id_prodotto = %s;"
            pk_value = (record_data.get('id_ordine'), record_data.get('id_prodotto')) # Chiave composita

        else:
            log.warning(f"Tabella '{table_name}' non gestita per il caricamento nel DW.")
            return False

        # Esegui l'operazione in base al tipo di cambiamento (op)
        if op == 'c' or op == 'r': # Create (inserimento) o Read (snapshot iniziale)
            cursor.execute(insert_sql, values)
            log.info(f"DW: Inserito/Aggiornato record in {table_name} (op={op}): {pk_value}")
        elif op == 'u': # Update (aggiornamento)
            # Per l'update, usiamo la stessa logica dell'insert con ON CONFLICT
            cursor.execute(insert_sql, values)
            log.info(f"DW: Aggiornato record in {table_name} (op={op}): {pk_value}")
        elif op == 'd': # Delete (cancellazione)
            if table_name == "ordini_prodotti":
                cursor.execute(delete_sql, pk_value) # Per chiave composita
            else:
                cursor.execute(delete_sql, (pk_value,))
            log.info(f"DW: Cancellato record da {table_name} (op={op}): {pk_value}")
        else:
            log.warning(f"DW: Operazione non supportata: {op} per tabella {table_name}.")
            return False
        
        conn.commit() # Committa la transazione dopo ogni operazione riuscita
        return True

    except Exception as e:
        conn.rollback() # Esegui il rollback in caso di errore
        log.error(f"Errore caricamento in DW per {table_name} (op={op}): {e} - Dati: {record_data}")
        return False
    finally:
        cursor.close()


def main():
    log.info(f"Avvio del Sink Consumer. Leggerà da topic con prefisso: {CONSUMER_TOPIC_PREFIX}.*")

    # Configurazione del client Schema Registry
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    log.info(f"SchemaRegistryClient inizializzato per URL: {SCHEMA_REGISTRY_URL}")

    # Configurazione del Consumer con AvroDeserializer
    consumer_conf = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'dw_sink_consumer_group', # Gruppo ID per il sink consumer
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False, # Gestiamo il commit manualmente
        'key.deserializer': AvroDeserializer(schema_registry_client),
        'value.deserializer': AvroDeserializer(schema_registry_client)
    }

    consumer = Consumer(consumer_conf)
    log.info(f"Consumer inizializzato per Kafka: {KAFKA_BOOTSTRAP_SERVERS}")

    consumer.subscribe([f'^{re.escape(CONSUMER_TOPIC_PREFIX)}\\..*'])
    log.info(f"Sink Consumer iscritto ai topic PULITI: ^{re.escape(CONSUMER_TOPIC_PREFIX)}\\..*")

    # Stabilisci la connessione al database una sola volta all'avvio
    db_conn = get_db_connection()
    if not db_conn:
        log.critical("Impossibile connettersi al database Data Warehouse. Il consumer non può funzionare.")
        return # Termina il consumer se non riesce a connettersi al DB

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    log.info(f"Raggiunta la fine della partizione {msg.partition()} del topic {msg.topic()}")
                elif msg.error():
                    log.error(f"Errore del sink consumer: {msg.error()}")
                continue

            try:
                message_key = msg.key()
                # cleaned_data_payload è il payload Avro deserializzato dal transformer
                # Ha la struttura definita in CLEANED_DATA_AVRO_SCHEMA_STR nel transformer
                cleaned_data_payload = msg.value() 
                
                log.info(f"--- Messaggio PULITO ricevuto da {msg.topic()} [{msg.partition()}] @ offset {msg.offset()} ---")
                log.info(f"  Chiave: {message_key}")
                log.info(f"  Dati Puliti per DW (payload): {cleaned_data_payload}")

                # Estrai il nome della tabella dal topic, es. da 'cdc.produzione.cleaned.public.clienti' -> 'clienti'
                full_topic_name = msg.topic()
                table_name = full_topic_name.split('.')[-1] 
                
                # Carica i dati nel DW
                if load_data_into_dw(db_conn, cleaned_data_payload, table_name):
                    consumer.commit(message=msg) # Committa solo se il caricamento nel DW ha successo
                else:
                    log.error(f"Fallito il caricamento nel DW per il messaggio: {cleaned_data_payload}. Non committato.")
                    # In un ambiente di produzione, qui potresti inviare a un DLQ per il DW
                    # o implementare una logica di retry.
                    # Per ora, non committiamo, quindi il messaggio verrà riletto.

            except Exception as e:
                log.error(f"Errore grave durante l'elaborazione del messaggio nel sink consumer: {e}", exc_info=True)
                # Non committare il messaggio in caso di errore grave per rielaborarlo
                pass

    except KeyboardInterrupt:
        log.info("Interruzione da tastiera rilevata.")
    finally:
        log.info("Chiusura sink consumer.")
        if db_conn:
            db_conn.close() # Chiudi la connessione al DB alla fine
            log.info("Connessione al database PostgreSQL chiusa.")
        consumer.close()

if __name__ == "__main__":
    main()
