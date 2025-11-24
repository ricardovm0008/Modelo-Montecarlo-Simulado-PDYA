import pika
import json
import time
import random
from datetime import datetime
from pika import PlainCredentials

class MonteCarloProducer:
    """
    PRODUCTOR PRINCIPAL PARA SIMULACIÓN MONTECARLO
    - Carga el modelo desde un archivo de texto
    - Genera escenarios usando distribuciones de probabilidad
    - Publica el modelo y los escenarios en RabbitMQ
    - Envía estadísticas al dashboard
    """

    def __init__(self, config_file="model_config.txt"):
        self.config_file = config_file
        #self.conn_params = pika.ConnectionParameters('172.26.165.228')
        credentials = PlainCredentials("ricardo", "1234")
        self.conn_params = pika.ConnectionParameters(
            '172.26.165.228', credentials=credentials
        )

        # Nombres de las colas que usará el sistema
        self.QUEUES = {
            "model": "model_queue",
            "scenarios": "scenarios_queue",
            "results": "results_queue",
        }
        # Exchange para enviar estadísticas al dashboard
        self.DASHBOARD_EXCHANGE = "dashboard_exchange"

        # Estructura de estadísticas internas del productor
        self.stats = {
            'scenarios_generated': 0,
            'scenarios_published': 0,
            'start_time': datetime.now(),
            'last_model_update': None
        }

        print("Productor Monte Carlo iniciado. Conectando a RabbitMQ...")

    # ---------------------------------------------------------------------
    # UTILIDAD: abrir conexión corta
    # ---------------------------------------------------------------------
    def _open_channel(self):
        """Abre una conexión corta y devuelve conexión + canal."""
        conn = pika.BlockingConnection(self.conn_params)
        return conn, conn.channel()

    # ---------------------------------------------------------------------
    def setup_queues(self):
        """Configura las colas y el exchange necesarios en RabbitMQ."""
        try:
            conn, ch = self._open_channel()

            # Declarar todas las colas usadas por el sistema
            for q in self.QUEUES.values():
                ch.queue_declare(queue=q, durable=True)

            # Exchange tipo fanout para estadísticas del dashboard
            ch.exchange_declare(
                exchange=self.DASHBOARD_EXCHANGE,
                exchange_type='fanout',
                durable=True
            )

            conn.close()
            print("Colas y exchange configurados.")
        except Exception as e:
            raise RuntimeError(f"Error configurando colas: {e}")

    # ---------------------------------------------------------------------
    def load_model_from_file(self):
        """
        Carga el modelo desde el archivo de configuración.
        Si el archivo no existe, crea un modelo de ejemplo.
        """
        try:
            with open(self.config_file, 'r') as f:
                lines = [l.strip() for l in f if l.strip()]
        except FileNotFoundError:
            return self.create_sample_model()

        model = {'function': '', 'variables': {}, 'timestamp': datetime.now().isoformat()}
        current_section = None

        for line in lines:
            if line.startswith("function:"):
                model['function'] = line.split(":", 1)[1].strip()

            elif line.startswith("variables:"):
                current_section = "vars"

            elif current_section == "vars" and ":" in line:
                var, cfg = line.split(":", 1)
                model['variables'][var.strip()] = cfg.strip()

        self.stats['last_model_update'] = datetime.now()
        print(f"Modelo cargado: {model['function']} con vars {list(model['variables'])}")
        return model

    # ---------------------------------------------------------------------
    def create_sample_model(self):
        """
        Crea un modelo de ejemplo y lo guarda en el archivo de configuración.
        """
        sample = {
            'function': 'x * y + z',
            'variables': {
                'x': 'normal, mean=100, std=15',
                'y': 'uniform, min=0.8, max=1.2',
                'z': 'exponential, rate=0.1'
            },
            'timestamp': datetime.now().isoformat()
        }

        with open(self.config_file, 'w') as f:
            f.write("function: x * y + z\nvariables:\n")
            for k, v in sample['variables'].items():
                f.write(f"  {k}: {v}\n")

        print("Modelo de ejemplo creado.")
        return sample

    # ---------------------------------------------------------------------
    def _parse_var(self, cfg):
        """
        Parsea la cadena de configuración de una variable
        y regresa el tipo de distribución y sus parámetros.
        """
        parts = [p.strip() for p in cfg.split(",")]
        params = {kv.split("=")[0].strip(): float(kv.split("=")[1]) for kv in parts[1:]}
        return parts[0], params

    # ---------------------------------------------------------------------
    def generate_scenario(self, model, scenario_id):
        """
        Genera un escenario usando las distribuciones definidas
        en el modelo para cada variable.
        """
        values = {}

        for var, cfg in model['variables'].items():
            dist, p = self._parse_var(cfg)

            if dist == "normal":
                values[var] = random.gauss(p["mean"], p["std"])
            elif dist == "uniform":
                values[var] = random.uniform(p["min"], p["max"])
            elif dist == "exponential":
                values[var] = random.expovariate(p["rate"])

        self.stats['scenarios_generated'] += 1
        return {"scenario_id": scenario_id, "values": values}

    # ---------------------------------------------------------------------
    def publish_model(self, model):
        """
        Publica el modelo en la cola de modelo con un TTL específico
        (caducidad del modelo en RabbitMQ).
        """
        try:
            conn, ch = self._open_channel()
            ch.basic_publish(
                exchange='',
                routing_key=self.QUEUES["model"],
                body=json.dumps(model),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    expiration='300000'   # 5 minutos
                )
            )
            conn.close()
            print("Modelo publicado con TTL=5 min")
        except Exception as e:
            print("Error publicando modelo:", e)

    # ---------------------------------------------------------------------
    def publish_scenario(self, scenario):
        """Publica un escenario individual en la cola de escenarios."""
        try:
            conn, ch = self._open_channel()
            ch.basic_publish(
                exchange='',
                routing_key=self.QUEUES["scenarios"],
                body=json.dumps(scenario),
                properties=pika.BasicProperties(delivery_mode=2)
            )
            conn.close()
            self.stats['scenarios_published'] += 1
        except Exception as e:
            print("Error publicando escenario:", e)

    # ---------------------------------------------------------------------
    def send_stats_to_dashboard(self):
        """Envía las estadísticas actuales del productor al dashboard."""
        try:
            conn, ch = self._open_channel()
            payload = {
                'type': 'producer_stats',
                'data': {
                    **self.stats,
                    'start_time': self.stats['start_time'].isoformat()
                    if self.stats['start_time'] else None,
                    'last_model_update': self.stats['last_model_update'].isoformat()
                    if self.stats['last_model_update'] else None
                },
                'timestamp': datetime.now().isoformat()
            }

            ch.basic_publish(
                exchange=self.DASHBOARD_EXCHANGE,
                routing_key='',
                body=json.dumps(payload)
            )
            conn.close()
        except Exception as e:
            print("Error enviando stats:", e)

    # ---------------------------------------------------------------------
    def start_production(self, num_scenarios=100):
        """
        Bucle principal del productor:
        - Configura colas
        - Carga y publica el modelo
        - Genera y publica 'num_scenarios' escenarios
        - Envía estadísticas al dashboard periódicamente
        """
        print(f"\nIniciando producción: {num_scenarios} escenarios")

        self.setup_queues()
        model = self.load_model_from_file()
        self.publish_model(model)

        # Enviar estadísticas iniciales antes de empezar
        self.send_stats_to_dashboard()

        for i in range(num_scenarios):
            scenario = self.generate_scenario(model, i)
            self.publish_scenario(scenario)

            # Cada 10 escenarios (y al final) se envían estadísticas y se imprime el progreso
            if (i + 1) % 10 == 0 or i == num_scenarios - 1:
                self.send_stats_to_dashboard()
                print(f"Escenarios publicados: {i + 1}/{num_scenarios}")

        print("Producción completada.")
        return True


# ---------------------------------------------------------------------
# EJECUCIÓN DEL PRODUCTOR
# ---------------------------------------------------------------------
if __name__ == "__main__":
    print("=" * 50)
    print("      PRODUCTOR MONTE CARLO DISTRIBUIDO")
    print("=" * 50)

    producer = MonteCarloProducer("model_config.txt")

    try:
        producer.start_production(num_scenarios=100)

        # Mantener el proceso vivo para seguir enviando estadísticas periódicas
        print("Productor activo. Enviando estadísticas en segundo plano...")
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.")
    except Exception as e:
        print("Error en el productor:", e)
