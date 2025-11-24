import pika
import json
import time
import random
from datetime import datetime
from pika import PlainCredentials

class MonteCarloConsumer:
    """
    CONSUMIDOR MONTE CARLO
    """

    def __init__(self, consumer_id=None):
        #self.conn_params = pika.ConnectionParameters('172.26.165.228')
        credentials = pika.PlainCredentials("ricardo", "1234")
        self.conn_params = pika.ConnectionParameters('172.26.165.228',credentials=credentials)

        self.consumer_id = consumer_id or f"consumer_{random.randint(1000, 9999)}"

        self.QUEUES = {
            "model": "model_queue",
            "scenarios": "scenarios_queue",
            "results": "results_queue"
        }
        self.DASHBOARD_EXCHANGE = "dashboard_exchange"

        self.current_model = None
        self.model_received = False

        # Stats corregidas
        self.stats = {
            'consumer_id': self.consumer_id,
            'scenarios_processed': 0,
            'scenarios_failed': 0,
            'start_time': datetime.now().isoformat(),
            'last_update': None,          # <-- CORREGIDO
            'status': 'starting',
            'current_model': None
        }

        print(f"CONSUMIDOR {self.consumer_id} inicializado.")

    # --------------------------------------------------------
    # Utility: open quick connection
    # --------------------------------------------------------
    def _open_channel(self):
        conn = pika.BlockingConnection(self.conn_params)
        return conn, conn.channel()

    # --------------------------------------------------------
    def setup_queues(self):
        """Configura colas + exchange."""
        try:
            conn, ch = self._open_channel()

            for q in self.QUEUES.values():
                ch.queue_declare(queue=q, durable=True)

            ch.exchange_declare(
                exchange=self.DASHBOARD_EXCHANGE,
                exchange_type='fanout',
                durable=True
            )
            conn.close()
        except Exception as e:
            raise RuntimeError(f"Error configurando colas: {e}")

    # --------------------------------------------------------
    def evaluate_model(self, values):
        """Evalúa la función usando eval() de forma controlada."""
        try:
            if not self.current_model:
                raise ValueError("Modelo no cargado")

            return eval(
                self.current_model['function'],
                {"__builtins__": {}},
                values
            )
        except Exception as e:
            raise RuntimeError(f"Error evaluando modelo: {e}")

    # --------------------------------------------------------
    def process_scenario(self, scenario):
        """Procesa un único escenario."""
        sid = scenario['scenario_id']
        values = scenario['values']
        
        # Actualizar timestamp CORRECTO
        self.stats['last_update'] = datetime.now().isoformat()

        try:
            result = self.evaluate_model(values)
            self.stats['scenarios_processed'] += 1

            return {
                'scenario_id': sid,
                'result': result,
                'consumer_id': self.consumer_id,
                'processed_at': datetime.now().isoformat(),
                'values_used': values
            }

        except Exception as e:
            self.stats['scenarios_failed'] += 1
            return {
                'scenario_id': sid,
                'result': None,
                'error': str(e),
                'consumer_id': self.consumer_id,
                'processed_at': datetime.now().isoformat(),
                'values_used': values
            }

    # --------------------------------------------------------
    def publish_result(self, result):
        """Publica resultado en la cola de resultados."""
        try:
            conn, ch = self._open_channel()
            ch.basic_publish(
                exchange='',
                routing_key=self.QUEUES["results"],
                body=json.dumps(result),
                properties=pika.BasicProperties(delivery_mode=2)
            )
            conn.close()
        except Exception as e:
            print("Error publicando resultado:", e)

    # --------------------------------------------------------
    def send_stats(self):
        """Envía estadísticas al dashboard."""
        try:
            conn, ch = self._open_channel()
            ch.basic_publish(
                exchange=self.DASHBOARD_EXCHANGE,
                routing_key='',
                body=json.dumps({
                    'type': 'consumer_stats',
                    'data': self.stats,
                    'timestamp': datetime.now().isoformat()
                })
            )
            conn.close()
        except Exception as e:
            print("Error enviando stats:", e)

    # --------------------------------------------------------
    def fetch_model_once(self):
        """Obtiene el modelo una sola vez."""
        try:
            conn, ch = self._open_channel()

            method, header, body = ch.basic_get(
                queue=self.QUEUES["model"], auto_ack=False
            )

            if method:
                self.current_model = json.loads(body)
                ch.basic_ack(method.delivery_tag)
                conn.close()

                self.model_received = True
                self.stats['current_model'] = self.current_model['function']
                self.stats['status'] = "model_loaded"
                print("Modelo cargado:", self.current_model['function'])
                return True

            conn.close()
            return False

        except Exception as e:
            print("Error obteniendo modelo:", e)
            return False

    # --------------------------------------------------------
    def process_available_scenarios(self):
        """Procesa hasta 10 escenarios por ciclo."""
        try:
            conn, ch = self._open_channel()
            count = 0

            for _ in range(10):
                method, header, body = ch.basic_get(
                    queue=self.QUEUES["scenarios"], auto_ack=False
                )

                if not method:
                    break

                scenario = json.loads(body)
                result = self.process_scenario(scenario)
                self.publish_result(result)
                ch.basic_ack(method.delivery_tag)
                count += 1

            conn.close()
            return count

        except Exception as e:
            print("Error procesando escenarios:", e)
            return 0

    # --------------------------------------------------------
    def start_consuming(self):
        """Bucle principal del consumidor."""
        self.setup_queues()
        self.stats['status'] = 'waiting_for_model'

        try:
            while True:

                # 1) Obtener modelo una vez
                if not self.model_received:
                    if not self.fetch_model_once():
                        print("Esperando modelo...")
                        time.sleep(2)
                        continue

                # 2) Procesar escenarios
                processed = self.process_available_scenarios()
                self.stats['status'] = (
                    'processing' if processed > 0 else 'waiting_for_scenarios'
                )

                # 3) Enviar stats (máx. 1 por ciclo)
                self.send_stats()

                # 4) Pausa (equilibrio)
                time.sleep(0.5 if processed else 1)

        except KeyboardInterrupt:
            self.stats['status'] = 'stopped'
            self.send_stats()

        except Exception as e:
            self.stats['status'] = 'error'
            self.stats['last_error'] = str(e)
            self.send_stats()
            print("Error crítico:", e)


# --------------------------------------------------------
# EJECUCIÓN
# --------------------------------------------------------
if __name__ == "__main__":
    print("=" * 50)
    print("      CONSUMIDOR MONTE CARLO DISTRIBUIDO")
    print("=" * 50)

    import sys
    cid = sys.argv[1] if len(sys.argv) > 1 else None

    consumer = MonteCarloConsumer(cid)
    consumer.start_consuming()
