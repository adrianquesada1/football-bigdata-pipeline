# Football Big Data Pipeline

Pipeline de datos end-to-end para estadísticas y eventos de fútbol en tiempo real, combinando procesamiento **batch** y **streaming** sobre una infraestructura Big Data desplegada en AWS.

El sistema ingesta datos históricos y en vivo desde [API-Football](https://www.api-football.com/), los procesa con Spark siguiendo una arquitectura de capas Bronze/Silver/Gold, y detecta eventos de gol en tiempo real mediante Kafka + Spark Structured Streaming.

## Arquitectura

```
API-Football ──▶ Airflow (ingesta batch) ──▶ S3 Bronze
                                                  │
                                                  ▼
                                    PySpark / SparkSQL (limpieza, esquemas)
                                                  │
                                                  ▼
                                              S3 Silver
                                                  │
                                                  ▼
                                   Agregación de KPIs (goles, posesión,
                                   precisión de pase, Dominance Index...)
                                                  │
                                                  ▼
                                              S3 Gold

API-Football (live) ──▶ Kafka Producer ──▶ topic football_events
                                                  │
                                                  ▼
                              Spark Structured Streaming (ventanas de 5 min)
                                                  │
                                                  ▼
                                    Detección de goles en tiempo real
```

**Stack:** Apache Airflow · Apache Spark / PySpark / Spark Structured Streaming · Apache Kafka · Docker & Docker Compose · Amazon S3 · Amazon EC2 · Jupyter Notebook

## Qué hace

- **Ingesta batch**: DAGs de Airflow que descargan estadísticas históricas de partidos respetando el límite de peticiones diarias de la API, y las almacenan sin transformar en la capa Bronze de S3.
- **Transformación Silver**: limpieza, tipado y normalización con PySpark/SparkSQL, generando tablas Parquet optimizadas separadas por partido y por equipo.
- **KPIs Gold**: métricas agregadas por equipo y temporada — partidos jugados/ganados/perdidos, goles a favor/en contra, precisión media de pase, puntos acumulados y un *Dominance Index* por partido.
- **Streaming en tiempo real**: un producer de Kafka consulta los partidos en directo y publica eventos de gol en el topic `football_events`; Spark Structured Streaming los consume y agrega en ventanas temporales de 5 minutos.
- **Infraestructura como código**: todo el stack se despliega mediante Docker Compose (broker de Kafka + Jupyter con PySpark), con scripts de comprobación de estado.

## Estructura del repositorio

```
├── docker/
│   ├── docker-compose.yaml       # Kafka broker + Spark/Jupyter
│   └── setup_kafka_spark.sh      # comprobación y setup de dependencias Kafka-Spark
├── streaming/
│   ├── producer_live.py          # productor Kafka: consulta API-Football y publica eventos de gol
│   ├── football_stream_simulator.sh  # simulador de eventos para pruebas locales
│   ├── read_kafka.sh             # consumidor de consola para inspeccionar el topic
│   └── streaming_goles.ipynb     # notebook Spark Structured Streaming (agregación por ventanas)
└── docs/
    └── screenshots/              # capturas del pipeline en ejecución
```

## Cómo ejecutarlo

1. Clona el repo y define tu API key de API-Football como variable de entorno:
   ```bash
   export API_FOOTBALL_KEY="tu_api_key_aqui"
   ```
2. Crea la red externa que usa Docker Compose (una sola vez):
   ```bash
   docker network create bigdata-network
   ```
3. Levanta la infraestructura (Kafka broker + Spark/Jupyter):
   ```bash
   cd docker
   docker compose up -d
   ```
   Esto arranca:
   - Un broker de Kafka (`localhost:9092`)
   - Un contenedor Jupyter con PySpark (`localhost:8888`, token `bigdata`)
4. Comprueba que los contenedores están operativos:
   ```bash
   bash setup_kafka_spark.sh
   ```
5. Lanza el productor de eventos en vivo:
   ```bash
   python3 ../streaming/producer_live.py
   ```
6. En otra terminal, inspecciona los eventos entrando al topic:
   ```bash
   bash ../streaming/read_kafka.sh
   ```
7. Abre `streaming/streaming_goles.ipynb` en Jupyter (`localhost:8888`) para ver la agregación en tiempo real por ventanas de 5 minutos.

> Nota: este repositorio incluye los componentes de streaming y orquestación. Los DAGs de Airflow y los notebooks de transformación Silver/Gold se han desarrollado en el mismo proyecto y no se han incorporado, solo se centra en la parte de streaming.

## Demo

[Vídeo de demostración](https://drive.google.com/file/d/1hh71q7na1qbM-bbLrhrauipQ03DxhDUB/view?usp=sharing) — pipeline de streaming en ejecución, desde la publicación de eventos en Kafka hasta la agregación de goles por ventanas temporales.

## Resultados

| Capa | Contenido |
|---|---|
| Bronze | Datos crudos de partidos y estadísticas, particionados por temporada |
| Silver | Tablas Parquet limpias y tipadas, separadas por partido/equipo |
| Gold | KPIs agregados por equipo y temporada, listos para BI/dashboard |
| Streaming | Eventos de gol detectados y agregados en ventanas de 5 minutos |

Capturas del pipeline en ejecución disponibles en [`docs/screenshots`](docs/screenshots).

## Autor

Adrián Quesada Martínez
