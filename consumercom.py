import matplotlib.pyplot as plt
from collections import Counter
from kafka import KafkaConsumer

# ================================
# CONFIGURACIÓN
# ================================
KAFKA_SERVER = 'iot.redesuvg.cloud:9092'
TOPIC = '22075'

# ================================
# TABLA DE DIRECCIONES
# ================================
DIRECCIONES = ['N', 'NO', 'O', 'SO', 'S', 'SE', 'E', 'NE']

# ================================
# DECODE
# ================================
def decode_datos(data_bytes):
    packed = (data_bytes[0] << 16) | (data_bytes[1] << 8) | data_bytes[2]

    temp_encoded = packed & 0x3FFF
    temperatura = temp_encoded / 100.0

    humedad = (packed >> 14) & 0x7F

    direccion_idx = (packed >> 21) & 0x07
    direccion_viento = DIRECCIONES[direccion_idx]

    return {
        "temperatura": round(temperatura, 2),
        "humedad": humedad,
        "direccion_viento": direccion_viento
    }

# ================================
# LISTAS PARA GRAFICAR
# ================================
all_temp = []
all_humedad = []
all_viento = []

# ================================
# CONSUMER
# ================================
def run_consumer():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_SERVER,
        group_id='compressed_monitor',
        auto_offset_reset='latest',
        enable_auto_commit=True
    )

    print(" CONSUMER CON DESCOMPRESIÓN")
    print(f" Topic: {TOPIC}")
    print("-" * 60)

    fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(12, 10))
    plt.ion()
    plt.show()

    contador = 0

    try:
        for mensaje in consumer:
            payload = mensaje.value
            datos = decode_datos(payload)

            all_temp.append(datos['temperatura'])
            all_humedad.append(datos['humedad'])
            all_viento.append(datos['direccion_viento'])

            contador += 1
            print(f"\n Mensaje #{contador}")
            print(f" Payload: {payload.hex()}")
            print(f" Temperatura: {datos['temperatura']}°C")
            print(f" Humedad: {datos['humedad']}%")
            print(f" Viento: {datos['direccion_viento']}")
            print("-" * 60)

            # ==== GRAFICACIÓN EN VIVO ====
            ax1.clear()
            ax2.clear()
            ax3.clear()

            ax1.plot(all_temp, 'r-o')
            ax1.set_title(f"Temperatura - Última: {all_temp[-1]}°C")
            ax1.grid(True)

            ax2.plot(all_humedad, 'b-s')
            ax2.set_title(f"Humedad - Última: {all_humedad[-1]}%")
            ax2.grid(True)

            conteo = Counter(all_viento)
            ax3.bar(DIRECCIONES, [conteo.get(d, 0) for d in DIRECCIONES])
            ax3.set_title(f"Viento - Última: {all_viento[-1]}")
            ax3.grid(True, axis='y')

            plt.tight_layout()
            plt.pause(0.1)

    except KeyboardInterrupt:
        print("\n Consumer detenido")
    finally:
        consumer.close()
        plt.close()


if __name__ == "__main__":
    run_consumer()
