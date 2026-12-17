# Distributed Job Orchestrator

Un orquestador de trabajos sobre un clúster Ray. Recibe trabajos por una API REST, decide en qué nodo corre cada instancia y las ejecuta como contenedores Docker. Incluye un CLI llamado `jobctl`.

> Es un prototipo. El escalado hacia abajo (cancelar instancias en ejecución) todavía no está implementado.

## Cómo funciona

- **head**: nodo de Ray sin CPUs. Ejecuta la API FastAPI y el bucle del orquestador.
- **worker**: nodos de Ray que ejecutan los contenedores. Cada uno corre su propio daemon de Docker.
- **API**: expone `/api/v0/jobs` y `/api/v0/nodes` en el puerto 8000. Documentación en `/docs`.
- **Dashboard de Ray**: puerto 8265.
- **Base de datos**: SQLite, en `/data/app.db` dentro del contenedor.

### El ciclo, a grandes rasgos

Un trabajo enviado por la API se guarda como una *submission* con tantas *instancias* pendientes como réplicas se pidan. Después, cada 10 segundos, el orquestador hace un ciclo (un *tick*) con tres pasos:

1. **Reconciliar**: consulta a Ray qué nodos existen y si están vivos, y pregunta a cada nodo qué contenedores tiene realmente. Con eso actualiza lo guardado: instancias que ya corren, que terminaron, o que vuelven a pendientes si su nodo dejó de estar disponible.
2. **Reenviar el estado deseado**: a cada nodo vivo le envía la lista completa de instancias que deberían estar corriendo en él. Como siempre es la lista completa, si un mensaje se pierde el siguiente lo corrige.
3. **Asignar**: cada instancia pendiente se asigna a un nodo vivo con CPU y memoria libres suficientes, respetando el nodo fijado si lo hay.

Un nodo nuevo, o uno que vuelve a estar disponible, pasa primero por una cuarentena: se le ordena no tener nada corriendo y solo recibe trabajo cuando está limpio.

El ciclo de vida de una instancia es: `pending` → `starting` → `running` → `finished`. Por eso un trabajo puede tardar uno o dos ciclos en verse como `running`.

## Requisitos

- Docker (con permiso para contenedores `privileged`).
- Python 3.12 para el CLI en tu máquina.
- Buena conexión a internet para la primera construcción.

## 1. Preparar el entorno de Python (para el CLI)

```bash
./scripts/setup.sh
source .venv/bin/activate
```

## 2. Crear la imagen de prueba

El entrypoint carga automáticamente `tests/fixtures/images/test_image.tar` en el Docker de cada nodo. Ese archivo hay que crearlo una vez:

```bash
docker build -t test_image:latest tests/fixtures/images
docker save -o tests/fixtures/images/test_image.tar test_image:latest
```

La imagen es Python 3.12 con `fish`. Si el `.tar` no existe, el sistema arranca igual, pero los trabajos de prueba fallarán por no encontrar la imagen.

## 3. Levantar el clúster

### Opción A: Sin Docker Compose

Cada nodo es un contenedor independiente, conectados por una red compartida.

```bash
# 1. Construir la imagen del proyecto
docker build -t orchestrator:latest .

# 2. Crear una red para que los workers encuentren al head por nombre
docker network create orchestrator-net

# 3. Levantar el head
docker run -d --name head --hostname head \
  --network orchestrator-net --privileged --shm-size=2gb \
  -p 8000:8000 -p 8265:8265 \
  -v "$(pwd)":/app \
  orchestrator:latest \
  bash -c "ray start --head --port=6379 --dashboard-host=0.0.0.0 --num-cpus=0 \
           && uvicorn main:api --host 0.0.0.0 --port 8000"

# 4. Levantar uno o más workers (cambia el nombre en cada uno)
docker run -d --name worker1 \
  --network orchestrator-net --privileged --shm-size=2gb \
  -v "$(pwd)":/app \
  orchestrator:latest \
  ray start --address=head:6379 --num-cpus=2 --block
```

Repite el paso 4 con `worker2`, `worker3`, etc. Logs: `docker logs -f head`.

Para apagar todo:

```bash
docker rm -f head worker1 worker2
docker network rm orchestrator-net
```

### Opción B: Con Docker Compose

Hace lo mismo que la opción A, con un solo comando.

```bash
docker compose up --build
```

Para más de un worker:

```bash
docker compose up --build --scale worker=3
```

### Comprobar que está vivo

```bash
curl http://localhost:8000/api/v0/nodes
```

Los nodos aparecen tras uno o dos ciclos. Primero salen como `cleaning` (cuarentena) y pasan a `available` cuando están limpios.

## 4. Usar el CLI

Desde la carpeta `src`, con el entorno activado:

```bash
cd src
python -m cli.main --help
```

La URL de la API se cambia con `JOBCTL_API_URL` (por defecto `http://localhost:8000/api/v0`).

**Enviar un trabajo** (devuelve el id):

```bash
python -m cli.main submit --image test_image:latest --replicas 1 -- echo hola
python -m cli.main submit --image test_image:latest --sh 'sleep 10 && echo hola'
python -m cli.main submit -i test_image:latest -r 2 --cpu 500 --memory 256Mi --node <node_id> -- echo hola
```

**Ver trabajos, estado y nodos**

```bash
python -m cli.main list
python -m cli.main status <job_id>
python -m cli.main nodes list
```

`status` muestra lo deseado frente a lo observado, cada instancia con su nodo y estado, y el stdout y stderr de las que terminaron.

**Escalar** (por ahora solo hacia arriba):

```bash
python -m cli.main scale <job_id> --replicas 3
```

## Estado actual y limitaciones

- El escalado hacia abajo y `delete` (que equivale a escalar a 0) no están implementados todavía. Cancelar instancias en ejecución exige coordinar la concurrencia con el scheduler, y se dejó para una versión posterior.
- El flujo básico se verificó manualmente: levantar el clúster, registrar los nodos, enviar un trabajo, ver cómo pasa a `running` y consultar su resultado con el CLI.
- `tests/end2end/job_is_executed.fish` usa la ruta `/api/v1` y campos de una versión anterior, pendiente de actualizar.
- El estado vive en SQLite dentro del contenedor del head, por lo que se pierde si se destruye el contenedor sin un volumen.

## Decisiones de diseño y trabajo futuro

Este prototipo se construyó sobre Ray y Python, como pedían los requisitos del proyecto. Ray ofrece de serie varias capacidades (gestión de nodos, ubicación de tareas, transporte), y el prototipo implementa su propia capa de orquestación por encima. Eso permitió estudiar el problema completo: asignación de recursos, reconciliación del estado deseado frente al observado y tolerancia a la caída de nodos. A cambio, algunas responsabilidades quedaron repartidas entre las dos capas, y esa coordinación añadió complejidad.

Como línea de trabajo futura, se plantea una versión nativa en **C#** que integre estas ideas de forma más directa:

- **Control completo de los nodos**: cada nodo se registraría en el orquestador mediante endpoints propios y enviaría un *heartbeat* periódico indicando que está vivo y qué recursos tiene, de modo que el orquestador decida por sí mismo la disponibilidad.
- **SDK de Docker en lugar de subprocesos**: hoy cada acción lanza un proceso `docker` y procesa su salida. Usar el SDK permitiría hablar directamente con el daemon, con un manejo de errores más preciso.
- **Escalado hacia abajo**: implementarlo de forma segura, de manera que solo el ciclo del orquestador modifique estados y la API se limite a registrar la intención.
- **Puntuación de nodos**: hoy cualquier nodo válido recibe el mismo puntaje. Se podría repartir o compactar la carga según los recursos libres.
- **Menos consultas a la base de datos** y **reintentos con backoff** para instancias fallidas.
