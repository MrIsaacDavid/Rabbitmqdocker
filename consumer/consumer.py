import pika, os, time

def connect():
    """Try to connect to RabbitMQ with retries."""
    for attempt in range(10):
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "localhost"))
            )
        except Exception as e:
            print(f"Connection failed ({e}), retrying in 5s...")
            time.sleep(5)
    raise Exception("Could not connect to RabbitMQ")

# Connect
connection = connect()
channel = connection.channel()

# --- Declare exchange ---
channel.exchange_declare(exchange='logs', exchange_type='topic', durable=True)

# --- Declare queues ---
channel.queue_declare(queue='error_queue', durable=True)
channel.queue_declare(queue='warn_queue', durable=True)

# --- Bind queues ---
channel.queue_bind(exchange='logs', queue='error_queue', routing_key='error.*')
channel.queue_bind(exchange='logs', queue='warn_queue', routing_key='warn.*')

# --- Consumers ---
def error_callback(ch, method, properties, body):
    print(f" [x] Error consumer received {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

def warn_callback(ch, method, properties, body):
    print(f" [x] Warn consumer received {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue='error_queue', on_message_callback=error_callback)
channel.basic_consume(queue='warn_queue', on_message_callback=warn_callback)

print(' [*] Waiting for messages from error_queue and warn_queue...')
channel.start_consuming()
