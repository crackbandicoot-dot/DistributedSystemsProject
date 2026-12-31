# Distributed Job Orchestrator

Un orquestador de trabajos sobre un clúster con **heads replicados por Raft** y **workers que hablan HTTP**. Recibe trabajos por una API REST, decide en qué nodo corre cada instancia y las ejecuta como contenedores Docker. Incluye un CLI llamado `jobctl`.

> Es un prototipo. El escalado hacia abajo (cancelar instancias en ejecución) todavía no está implementado.

## Cómo funciona

- **heads** (5 réplicas): cada head corre la API FastAPI en el puerto 8000 y el bucle del orquestador. Están coordinados por Raft (`RAFT_MEMBER_ID` / `RAFT_PEERS`), de modo que comparten una única vista del estado y sobreviven a la caída de alguno de ellos. Cada uno persiste su copia de SQLite en su propio volumen (`headN_data:/data`).
- **workers**: corren su propio daemon de Docker y exponen una API HTTP en el puerto 9000. Se registran contra los heads (`HEAD_URLS`) y envían heartbeats; los heads les envían el estado deseado y les consultan qué contenedores tienen realmente.
- **API**: expuesta en los puertos 8000–8004 del host (mapeados al 8000 interno de cada head). Documentación en `/docs`.
- **Base de datos**: SQLite por head, en `/data/app.db`, persistido en el volumen de cada réplica.

### El ciclo, a grandes rasgos

Un trabajo enviado por la API se guarda como una *submission* con tantas *instancias* pendientes como réplicas se pidan. Después, cada 10 segundos, el orquestador hace un ciclo (un *tick*) con tres pasos:

1. **Reconciliar**: consulta a cada worker registrado si sigue vivo y qué contenedores tiene realmente. Con eso actualiza lo guardado: instancias que ya corren, que terminaron, o que vuelven a pendientes si su nodo dejó de estar disponible.
2. **Reenviar el estado deseado**: a cada worker vivo le envía la lista completa de instancias que deberían estar corriendo en él. Como siempre es la lista completa, si un mensaje se pierde el siguiente lo corrige.
3. **Asignar**: cada instancia pendiente se asigna a un worker vivo con CPU y memoria libres suficientes, respetando el nodo fijado si lo hay.

Un worker nuevo, o uno que vuelve a estar disponible, pasa primero por una cuarentena: se le ordena no tener nada corriendo y solo recibe trabajo cuando está limpio.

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

El entrypoint carga automáticamente `tests/fixtures/images/test_image.tar` en el Docker de cada worker. Ese archivo hay que crearlo una vez:

```bash
docker build -t test_image:latest tests/fixtures/images
docker save -o tests/fixtures/images/test_image.tar test_image:latest
```

La imagen es Python 3.12 con `fish`. Si el `.tar` no existe, el sistema arranca igual, pero los trabajos de prueba fallarán por no encontrar la imagen.

## 3. Levantar el clúster

### Opción A: Sin Docker Compose

Cada head y cada worker es un contenedor independiente, conectados por una red compartida.

#### 1. Construir las imágenes

```bash
docker build -f Dockerfile.raft -t orchestrator-head .
docker build -t orchestrator-worker .
```

#### 2. Crear una red para que los nodos se encuentren por nombre

```bash
docker network create orchestrator-net
```

#### 3. Levantar los 5 heads

Cada head necesita:

- un `--name` / `--hostname` distinto,
- un `RAFT_MEMBER_ID` único,
- un `RAFT_PEERS` con los otros cuatro heads,
- un puerto del host distinto (`8000`…`8004`),
- su propio volumen de datos (`headN_data:/data`).

```bash
docker run -d --name head1 --hostname head1 \
  --network orchestrator-net \
  -p 8000:8000 \
  -v head1_data:/data \
  -e RAFT_MEMBER_ID=head1 \
  -e RAFT_PEERS='{"head2":"http://head2:8000","head3":"http://head3:8000","head4":"http://head4:8000","head5":"http://head5:8000"}' \
  orchestrator-head

docker run -d --name head2 --hostname head2 \
  --network orchestrator-net \
  -p 8001:8000 \
  -v head2_data:/data \
  -e RAFT_MEMBER_ID=head2 \
  -e RAFT_PEERS='{"head1":"http://head1:8000","head3":"http://head3:8000","head4":"http://head4:8000","head5":"http://head5:8000"}' \
  orchestrator-head

docker run -d --name head3 --hostname head3 \
  --network orchestrator-net \
  -p 8002:8000 \
  -v head3_data:/data \
  -e RAFT_MEMBER_ID=head3 \
  -e RAFT_PEERS='{"head1":"http://head1:8000","head2":"http://head2:8000","head4":"http://head4:8000","head5":"http://head5:8000"}' \
  orchestrator-head

docker run -d --name head4 --hostname head4 \
  --network orchestrator-net \
  -p 8003:8000 \
  -v head4_data:/data \
  -e RAFT_MEMBER_ID=head4 \
  -e RAFT_PEERS='{"head1":"http://head1:8000","head2":"http://head2:8000","head3":"http://head3:8000","head5":"http://head5:8000"}' \
  orchestrator-head

docker run -d --name head5 --hostname head5 \
  --network orchestrator-net \
  -p 8004:8000 \
  -v head5_data:/data \
  -e RAFT_MEMBER_ID=head5 \
  -e RAFT_PEERS='{"head1":"http://head1:8000","head2":"http://head2:8000","head3":"http://head3:8000","head4":"http://head4:8000"}' \
  orchestrator-head
```

> Si la imagen `orchestrator-head` no arranca la API por defecto, agregá al final de cada `docker run`:
> `uvicorn main:api --host 0.0.0.0 --port 8000`

#### 4. Levantar uno o más workers

El worker debe apuntar a todos los heads mediante `HEAD_URLS`, tener Docker privilegiado y montar el proyecto en `/app`.

```bash
docker run -d --name worker1 --hostname worker1 \
  --network orchestrator-net \
  --privileged \
  -v "$(pwd)":/app \
  -e HEAD_URLS=http://head1:8000,http://head2:8000,http://head3:8000,http://head4:8000,http://head5:8000 \
  -e WORKER_CPUS=2 \
  -e WORKER_MEMORY_BYTES=2147483648 \
  orchestrator-worker \
  uvicorn worker.main:api --host 0.0.0.0 --port 9000
```

Para agregar más workers, repetí el comando cambiando `--name worker1 --hostname worker1` por `worker2`, `worker3`, etc.

#### 5. Comprobar que está vivo

```bash
curl http://localhost:8000/api/v0/nodes
# o contra cualquiera de los otros heads: 8001, 8002, 8003, 8004
```

Los nodos aparecen tras uno o dos ciclos. Primero salen como `cleaning` (cuarentena) y pasan a `available` cuando están limpios.

Logs:

```bash
docker logs -f head1
docker logs -f worker1
```

#### 6. Apagar todo

```bash
docker rm -f head1 head2 head3 head4 head5 worker1
docker network rm orchestrator-net
```

Los volúmenes `head1_data`…`head5_data` siguen existiendo aunque borres los contenedores. Si querés borrar también el estado persistido:

```bash
docker volume rm head1_data head2_data head3_data head4_data head5_data
```

---

### Opción B: Con Docker Compose

Hace lo mismo que la opción A, con un solo comando.

```bash
docker compose up --build
```

Para más de un worker:

```bash
docker compose up --build --scale worker=3
```

Para apagar todo:

```bash
docker compose down
```

Si querés conservar los volúmenes de datos entre corridas, no uses `-v`. Si querés borrar también el estado persistido:

```bash
docker compose down -v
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

La URL de la API se cambia con `JOBCTL_API_URL` (por defecto `http://localhost:8000/api/v0`). Con los heads replicados podés apuntar a cualquiera de ellos (`8000`…`8004`).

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

**Escalar**

```bash
python -m cli.main scale <job_id> --replicas 3
```

## Decisiones de diseño y trabajo futuro

Esta versión abandonó Ray e implementó su propia arquitectura: **heads replicados por Raft** para tener alta disponibilidad y una única vista del estado, y **workers con API HTTP** que se registran ellos mismos contra los heads (`HEAD_URLS`) y reportan su capacidad (`WORKER_CPUS`, `WORKER_MEMORY_BYTES`). Así el orquestador controla de punta a punta la disponibilidad de los nodos, el envío del estado deseado y la reconciliación, sin depender de la capa de ubicación de tareas de Ray.

Líneas de trabajo futuro que siguen abiertas:

- **SDK de Docker en lugar de subprocesos**: hoy cada acción lanza un proceso `docker` y procesa su salida. Usar el SDK permitiría hablar directamente con el daemon, con un manejo de errores más preciso.
- **Puntuación de nodos**: hoy cualquier nodo válido recibe el mismo puntaje. Se podría repartir o compactar la carga según los recursos libres.
- **Menos consultas a la base de datos** y **reintentos con backoff** para instancias fallidas.
