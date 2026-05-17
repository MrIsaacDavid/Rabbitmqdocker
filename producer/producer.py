import pika, os, time

# --- Retry loop to wait for RabbitMQ ---
for attempt in range(10):
    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=os.getenv("RABBIT_HOST", "rabbitmq"))
        )
        print("Connected to RabbitMQ")
        break
    except pika.exceptions.AMQPConnectionError:
        print("RabbitMQ not ready, retrying...")
        time.sleep(3)
else:
    raise Exception("Could not connect to RabbitMQ after retries")

channel = connection.channel()

# --- Declare a topic exchange ---
channel.exchange_declare(exchange='logs', exchange_type='topic', durable=True)

# --- Declare queues explicitly ---
channel.queue_declare(queue='error_queue', durable=True)
channel.queue_declare(queue='warn_queue', durable=True)

# --- Bind queues to exchange ---
channel.queue_bind(exchange='logs', queue='error_queue', routing_key='error.*')
channel.queue_bind(exchange='logs', queue='warn_queue', routing_key='warn.*')

# --- Keep resending messages every 5 seconds ---
counter = 1
while True:
    # Send one error + one warning message each cycle
    error_body = f"Error message {counter}"
    warn_body = f"Warning message {counter}"

    channel.basic_publish(
        exchange='logs',
        routing_key='error.db',
        body=error_body,
        properties=pika.BasicProperties(delivery_mode=2)
    )
    print(f" [x] Sent error.db: {error_body}")

    channel.basic_publish(
        exchange='logs',
        routing_key='warn.api',
        body=warn_body,
        properties=pika.BasicProperties(delivery_mode=2)
    )
    print(f" [x] Sent warn.api: {warn_body}")

    counter += 1
    time.sleep(5)  # wait 5 seconds before sending again
