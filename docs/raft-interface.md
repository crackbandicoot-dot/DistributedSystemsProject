# Integración de Raft en los nodos Control Plane

## 1. Objetivo

Este documento define cómo integrar el mecanismo de consenso Raft en los nodos Control Plane del proyecto.

El objetivo es que cada Control Plane sea un participante Raft real, con las mismas capacidades que los nodos de la implementación Raft existente:

- Participar en elecciones de líder.
- Solicitar y conceder votos.
- Mantener comunicación mediante heartbeats.
- Mantener el término actual y el estado de votación.
- Replicar entradas del log.
- Obtener confirmación de commit mediante quórum.
- Recuperarse después de una caída.
- Sincronizar su log cuando vuelve a incorporarse al clúster.
- Conocer su propio estado y el líder actual.

Los tres Control Plane deben funcionar como un único clúster Raft.

El orquestador debe utilizar la interfaz de liderazgo para conocer el estado de su participante. Su bucle de reconciliación solamente debe ejecutarse cuando el Control Plane local sea el líder.

El mecanismo debe funcionar en modalidad **activo-pasivo**: existe un único líder operativo y los demás nodos permanecen como followers o candidatos durante las elecciones.

## 2. Arquitectura de integración

La integración debe respetar la separación entre la implementación de Raft y los componentes de aplicación.

```text
                    Control Plane Cluster
              ┌────────────┬────────────┬────────────┐
              │            │            │            │
           CP-1          CP-2         CP-3
              │            │            │
         ┌────▼────┐  ┌────▼────┐  ┌────▼────┐
         │ Raft    │◄─► Raft   │◄─► Raft   │
         │Election │  │Election │  │Election │
         └────┬────┘  └────┬────┘  └────┬────┘
              │            │            │
         ┌────▼────┐  ┌────▼────┐  ┌────▼────┐
         │Orchestr.│  │Orchestr.│  │Orchestr.│
         └─────────┘  └─────────┘  └─────────┘
```

Cada Control Plane dispone de:

1. Una instancia independiente de `RaftElection`.
2. Una identidad Raft única.
3. Una configuración que identifica a los demás miembros.
4. Un almacenamiento persistente propio para el estado Raft.
5. Un transporte para comunicarse con los peers.
6. Una instancia del orquestador que consulta el estado de Raft.

Los tres participantes ejecutan la misma implementación. Lo que cambia entre ellos es su configuración e identidad.

### 2.1 Responsabilidades

| Componente | Responsabilidad |
|---|---|
| `LeadershipProtocol` | Define el contrato público de integración. |
| `RaftElection` | Implementa el comportamiento Raft. |
| `RaftStore` | Persiste el estado necesario para recuperar el participante. |
| `PeerTransport` | Comunica los participantes mediante RPC. |
| FastAPI lifespan | Construye, inicia y detiene el participante. |
| Dependencies | Permite acceder al participante desde la aplicación. |
| Orchestrator | Ejecuta la reconciliación cuando el nodo local es líder. |

El orquestador no debe implementar elecciones, gestionar términos ni enviar heartbeats por su cuenta. Esas responsabilidades pertenecen a Raft.

## 3. Contrato público: LeadershipProtocol

Ubicación:

`src/consensus/contracts.py`

La interfaz pública es:

```python
@runtime_checkable
class LeadershipProtocol(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    def status(self) -> LeadershipStatus: ...
    def diagnostic_status(self) -> RaftDiagnosticStatus: ...
    def require_leader(self) -> None: ...

    async def propose(
        self,
        command_type: str,
        payload: dict[str, JsonValue],
    ) -> LogEntry: ...

    async def get_committed_commands(
        self,
        start_index: int = 1,
    ) -> tuple[LogEntry, ...]: ...

    async def receive_request_vote(
        self,
        request: VoteRequest,
    ) -> VoteResponse: ...

    async def receive_append_entries(
        self,
        request: AppendEntriesRequest,
    ) -> AppendEntriesResponse: ...
```

Esta interfaz representa las capacidades que el resto del proyecto puede utilizar sin depender de la implementación concreta.

Los componentes de aplicación deben depender de `LeadershipProtocol`, no importar `RaftElection` directamente.

### 3.1 `start()`

```python
async def start(self) -> None:
    ...
```

Inicializa el participante Raft.

Debe encargarse de:

- Recuperar el estado persistente.
- Restaurar el término y la información de votación.
- Recuperar los índices y el log.
- Inicializar los recursos de comunicación.
- Iniciar los mecanismos de elección y heartbeat.
- Permitir que el nodo participe en las elecciones.

El método debe ser asíncrono porque la inicialización puede requerir operaciones de almacenamiento y comunicación.

La aplicación no debe considerar operativo al participante hasta que su inicialización haya terminado correctamente.

### 3.2 `stop()`

```python
async def stop(self) -> None:
    ...
```

Detiene el participante Raft de forma controlada.

Debe:

- Detener las tareas internas de Raft.
- Cancelar o finalizar las tareas de comunicación.
- Liberar los recursos del transporte.
- Evitar que queden tareas ejecutándose después del cierre de la aplicación.

No debe eliminar el estado persistente.

Al reiniciar el proceso, el participante debe poder recuperar su estado anterior.

### 3.3 `status()`

```python
def status(self) -> LeadershipStatus:
    ...
```

Devuelve el estado actual del participante.

El orquestador utiliza este método para conocer su rol.

Debe permitir identificar, como mínimo:

- El rol local: follower, candidate o leader.
- El término actual.
- El identificador del líder conocido, cuando exista.

Ejemplo conceptual:

```python
status = raft.status()

if status.role is RaftRole.LEADER:
    # El participante local es el líder conocido.
    ...
```

El estado de liderazgo puede cambiar en cualquier momento. Por ello, no debe consultarse una sola vez al iniciar el orquestador.

**Importante:** que `status()` indique `LEADER` no significa que una operación ya esté comprometida en el clúster. La confirmación de comandos debe realizarse mediante `propose()`.

### 3.4 `diagnostic_status()`

```python
def diagnostic_status(self) -> RaftDiagnosticStatus:
    ...
```

Devuelve información ampliada para diagnóstico.

Se utiliza para:

- Consultar el estado interno del participante.
- Investigar problemas de comunicación.
- Examinar términos y progreso de replicación.
- Diagnosticar elecciones fallidas.
- Identificar problemas de sincronización.

Este método está destinado principalmente a monitorización, endpoints de diagnóstico y herramientas de administración.

No debe utilizarse como mecanismo de autorización de operaciones.

### 3.5 `require_leader()`

```python
def require_leader(self) -> None:
    ...
```

Comprueba si el participante local es el líder.

Si no lo es, debe lanzar `NotLeaderError`.

Esta operación permite rechazar solicitudes que requieren liderazgo local.

Ejemplo:

```python
try:
    raft.require_leader()
except NotLeaderError:
    # El nodo no puede ejecutar esta operación como líder.
    ...
```

La excepción debería proporcionar, cuando estén disponibles:

- Identificador del líder conocido.
- Término actual.

La comprobación no sustituye al commit por quórum. Para registrar comandos autoritativos debe utilizarse `propose()`.

### 3.6 `propose()`

```python
async def propose(
    self,
    command_type: str,
    payload: dict[str, JsonValue],
) -> LogEntry:
    ...
```

Propone un comando al clúster Raft.

Es la operación que permite al orquestador registrar decisiones que deben ser aceptadas por el clúster.

Ejemplo:

```python
entry = await raft.propose(
    command_type="INSTANCE_DESIRED_STATE_CHANGED",
    payload={
        "instance_id": "instance-123",
        "desired_state": "running",
    },
)
```

El participante debe encargarse de:

1. Comprobar que puede aceptar la propuesta como líder.
2. Añadir la entrada al log.
3. Replicar la entrada a los followers.
4. Esperar la confirmación del quórum.
5. Avanzar el índice de commit conforme a las reglas de Raft.
6. Aplicar las entradas comprometidas.
7. Devolver la entrada comprometida.

Si el nodo pierde el liderazgo durante la operación, no debe confirmar una entrada que no haya alcanzado las condiciones de commit.

El programador no debe implementar manualmente la replicación ni calcular el quórum desde el orquestador.

En un clúster de tres miembros, el quórum es de dos participantes.

**Importante:** el commit del log Raft y la actualización de las tablas de negocio son responsabilidades distintas. La integración debe definir cómo se aplican los comandos comprometidos a la máquina de estados de la aplicación.

### 3.7 `get_committed_commands()`

```python
async def get_committed_commands(
    start_index: int = 1,
) -> tuple[LogEntry, ...]:
    ...
```

Devuelve las entradas comprometidas a partir del índice indicado.

Se utiliza para recuperar o reconstruir el estado de aplicación a partir del log.

Ejemplo:

```python
commands = await raft.get_committed_commands(start_index=1)

for command in commands:
    await state_machine.apply(command)
```

La máquina de estados debe procesar las entradas en orden de índice.

La aplicación debe evitar aplicar dos veces una misma entrada cuando se produzcan reinicios o reintentos. Para ello debe mantener un índice de aplicación persistente o utilizar otro mecanismo equivalente de deduplicación.

El método no debe devolver entradas que todavía no estén comprometidas.

### 3.8 `receive_request_vote()`

```python
async def receive_request_vote(
    self,
    request: VoteRequest,
) -> VoteResponse:
    ...
```

Procesa una solicitud de voto recibida de otro participante.

Debe respetar las reglas de elección de Raft:

- Rechazar términos inferiores al término local.
- Actualizar el término cuando corresponda.
- Conceder como máximo un voto por término.
- Comprobar que el log del candidato está suficientemente actualizado.
- Persistir el voto antes de responder afirmativamente.

Este método se invoca desde el endpoint RPC interno correspondiente.

No debe ser invocado directamente por el orquestador.

### 3.9 `receive_append_entries()`

```python
async def receive_append_entries(
    self,
    request: AppendEntriesRequest,
) -> AppendEntriesResponse:
    ...
```

Procesa las solicitudes `AppendEntries` recibidas de otro participante.

Se utiliza para:

- Recibir heartbeats.
- Reconocer al líder actual.
- Replicar entradas del log.
- Detectar inconsistencias entre logs.
- Sincronizar followers atrasados.
- Actualizar el índice de commit cuando corresponda.

Debe respetar los términos y las reglas de consistencia del log de Raft.

Este método también se invoca desde el endpoint RPC interno, no desde el orquestador.

## 4. Integración con FastAPI

La instancia Raft debe crearse durante el ciclo de vida de cada Control Plane.

Ubicación:

`src/api/lifespan.py`

Ejemplo de integración:

```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    raft: LeadershipProtocol = RaftElection(
        config=raft_config,
        store=raft_store,
        transport=raft_transport,
    )

    await raft.start()
    app.state.raft = raft

    try:
        yield
    finally:
        await raft.stop()
```

Los nombres de configuración y adaptadores deben corresponder a los componentes reales del proyecto.

Cada proceso debe crear su propia instancia. No se debe compartir una única instancia Python entre los tres Control Plane.

Si `start()` falla, la aplicación no debe continuar como si tuviera un participante Raft operativo.

### 4.1 Acceso mediante dependencias

Ubicación:

`src/api/dependencies.py`

```python
from fastapi import Request

from src.consensus.contracts import LeadershipProtocol


def get_raft(request: Request) -> LeadershipProtocol:
    return request.app.state.raft
```

Los endpoints que necesiten consultar el liderazgo pueden recibir esta dependencia.

Ejemplo:

```python
@router.get("/leadership")
async def get_leadership(
    raft: LeadershipProtocol = Depends(get_raft),
):
    return raft.status()
```

La dependencia debe devolver el participante correspondiente al proceso que está atendiendo la solicitud.

## 5. Integración con el orquestador

El orquestador debe conocer el estado de liderazgo de su propio Control Plane.

No debe asumir que el nodo seguirá siendo líder durante toda su ejecución.

La reconciliación debe estar activa únicamente mientras el participante local sea líder.

Ejemplo conceptual:

```python
async def run_orchestrator(
    raft: LeadershipProtocol,
    orchestrator: Orchestrator,
) -> None:
    while True:
        status = raft.status()

        if status.role is RaftRole.LEADER:
            await orchestrator.reconcile()
        else:
            await asyncio.sleep(0.1)
```

Este ejemplo representa la condición de liderazgo. En la integración definitiva, el ciclo de reconciliación debe poder detenerse y reanudarse de forma controlada, sin crear varias tareas simultáneas.

### 5.1 Cambio de liderazgo

Cuando un follower se convierte en líder:

1. El participante Raft comunica el nuevo rol mediante su estado.
2. El supervisor del orquestador detecta el cambio.
3. El nodo activa su reconciliador.
4. El reconciliador recupera o verifica el estado de aplicación necesario.
5. Comienza a procesar las tareas pendientes.

Cuando el líder pierde el liderazgo:

1. Raft actualiza su estado local.
2. El supervisor detecta que el nodo ya no es líder.
3. El reconciliador se detiene.
4. El nodo deja de iniciar nuevas operaciones autoritativas.

El cambio de rol debe gestionarse durante la ejecución, no solamente al arrancar la aplicación.

### 5.2 Operaciones del orquestador

Las decisiones que deban ser autoritativas para el clúster deben registrarse mediante `propose()`.

Ejemplo:

```python
await raft.propose(
    command_type="JOB_REPLICAS_CHANGED",
    payload={
        "job_id": "job-123",
        "replicas": 3,
    },
)
```

El orquestador no debe escribir directamente en su base de datos local una decisión que necesite ser consistente entre los Control Plane sin definir antes cómo se coordina esa escritura con el log comprometido.

Las operaciones derivadas de comandos comprometidos deben aplicarse de forma ordenada e idempotente.

## 6. Configuración del clúster

Los tres Control Plane deben tener identidades diferentes.

Ejemplo conceptual:

| Control Plane | Identidad | Peers |
|---|---|---|
| CP-1 | `node-1` | `node-2`, `node-3` |
| CP-2 | `node-2` | `node-1`, `node-3` |
| CP-3 | `node-3` | `node-1`, `node-2` |

Los tres deben utilizar:

- El mismo identificador lógico de clúster.
- La misma membresía estática.
- Direcciones de red alcanzables entre los participantes.
- Una configuración compatible de tiempos de elección y comunicación.

Cada Control Plane debe disponer de su propio volumen de persistencia Raft.

No deben compartir el mismo archivo SQLite de estado Raft.

La configuración debe permitir que cualquier participante conozca a los otros dos, incluso después de reiniciarse.

## 7. Comportamiento ante fallos

### 7.1 Caída del follower

Si cae un follower:

- El líder continúa operando.
- El clúster conserva el quórum de dos miembros.
- Las propuestas pueden continuar.
- El follower recuperado debe sincronizarse con el líder.

### 7.2 Caída del líder

Si cae el líder:

- Los followers dejan de recibir heartbeats.
- Se inicia el proceso de elección.
- Los participantes intercambian solicitudes de voto.
- Un candidato obtiene el liderazgo al reunir el quórum.
- El nuevo líder puede continuar aceptando propuestas.

El orquestador del nuevo líder debe activarse después de detectar su nuevo rol.

### 7.3 Recuperación del nodo caído

Cuando el participante vuelve a arrancar:

- Recupera su estado persistente.
- Se comunica con los peers.
- Reconoce los términos actuales.
- Se incorpora como follower cuando corresponda.
- Recibe las entradas que le falten.
- Actualiza su estado de commit y aplicación según el protocolo implementado.

La recuperación no debe requerir intervención manual para reconstruir el log.

### 7.4 Pérdida de quórum

En un clúster de tres participantes, si solamente queda disponible uno:

- No existe quórum.
- No se deben confirmar nuevas entradas.
- El sistema no debe permitir que un nodo actúe como autoridad de escritura por el mero hecho de conservar un estado local de líder.
- Las operaciones que requieren commit deben fallar o permanecer pendientes según el contrato de la implementación.

Cuando se recupera la conectividad entre suficientes miembros, Raft puede volver a establecer el liderazgo y continuar.

## 8. Gestión de errores

La integración debe distinguir los errores de liderazgo, comunicación, persistencia y replicación.

| Error | Significado | Comportamiento esperado |
|---|---|---|
| `NotLeaderError` | El participante local no es líder. | Rechazar la operación o redirigir al líder conocido. |
| Error de quorum | No se puede confirmar una entrada. | No considerar comprometida la operación. |
| Error de transporte | No se puede contactar con un peer. | Aplicar los reintentos y timeouts del transporte. |
| Error de persistencia | No se puede guardar el estado Raft. | No continuar como si la operación hubiera sido durable. |
| Error de protocolo | La solicitud recibida no cumple el contrato Raft. | Rechazar la solicitud y registrar el diagnóstico. |
| Error de inicialización | No se pudo iniciar el participante. | No iniciar el Control Plane como si Raft funcionara. |

Los nombres concretos de las excepciones deben corresponder a las clases definidas por la implementación. No deben crearse excepciones duplicadas en el orquestador.

### 8.1 `NotLeaderError`

Ejemplo:

```python
try:
    await raft.propose(
        command_type="JOB_CREATED",
        payload=payload,
    )
except NotLeaderError as exc:
    # El nodo local no puede aceptar la propuesta.
    ...
```

Cuando se conozca el líder, el sistema puede informar de su identificador al cliente.

No se debe asumir que el líder conocido sigue disponible cuando se devuelve la respuesta.

### 8.2 Resultado incierto de una propuesta

Una operación puede sufrir un timeout después de que el líder haya replicado o comprometido una entrada, pero antes de que el cliente reciba la respuesta.

Por tanto, un timeout no demuestra que el comando no se haya ejecutado.

Las propuestas de negocio deben incluir identificadores de operación estables y la máquina de estados debe gestionar duplicados.

No se debe repetir una operación no idempotente utilizando un identificador nuevo sin comprobar su estado anterior.

## 9. Endpoints internos Raft

Los endpoints internos permiten que los participantes intercambien los mensajes del protocolo.

Se deben mantener separados de la API pública del orquestador.

Rutas previstas:

| Método | Ruta | Función |
|---|---|---|
| POST | `/internal/raft/request-vote` | Solicitar o procesar un voto. |
| POST | `/internal/raft/append-entries` | Heartbeats y replicación del log. |
| GET | `/internal/raft/status` | Consultar el estado de un participante. |

Los endpoints de escritura deben delegar en:

- `receive_request_vote()`
- `receive_append_entries()`

El endpoint de diagnóstico debe consultar el estado del participante.

Las comunicaciones entre peers deben utilizar timeouts limitados y controles de acceso que impidan que clientes externos invoquen RPC internos.




## Guia de uso:

### Dependencias necesarias:

RaftElection recibe tres dependencias principales:
- RaftConfig: identidad local, miembros pares y parámetros de Raft.
- RaftStore: persistencia del estado Raft y del log.
- PeerTransport: envío de RPC a los otros participantes.
- 
El constructor de la implementación es:

```
RaftElection(
    config: RaftConfig,
    store: RaftStore,
    transport: PeerTransport,
    clock=time.monotonic,
    random_uniform=random.uniform,
)
```

Los parámetros clock y random_uniform son opcionales y permiten controlar el tiempo y la aleatoriedad, principalmente en pruebas.

El integrador debe utilizar las implementaciones concretas de RaftStore y PeerTransport disponibles en el proyecto.
### Configurar el participante

El siguiente ejemplo muestra la configuración del Control Plane 1:
```
6onfig = RaftConfig(
    member_id="node-1",
    peer_ids=("node-2", "node-3"),
    # Configurar aquí los demás parámetros
    # exigidos por la definición actual de RaftConfig.
)
```

Para el Control Plane 2:
```
config = RaftConfig(
    member_id="node-2",
    peer_ids=("node-1", "node-3"),
)
```

Para el Control Plane 3:
```
config = RaftConfig(
    member_id="node-3",
    peer_ids=("node-1", "node-2"),
)
```

Cada miembro debe tener un member_id estable y único. Los peer_ids deben coincidir con los identificadores que los demás participantes utilizan para dirigirse a él.

Los parámetros temporales de Raft deben configurarse de manera coherente con las condiciones de red y los valores establecidos para el clúster.
### Construir el almacenamiento y el transporte
### Almacenamiento
El almacenamiento debe ser local al participante y persistente entre reinicios.

Debe conservar el estado durable que exige la implementación Raft, como el término, el voto y las entradas del log, según las capacidades del RaftStore actual.

Ejemplo conceptual:
```
store = SQLiteRaftStore(
    # Ruta exclusiva y persistente de este Control Plane.
)
```

Cada Control Plane debe tener una ruta propia:
Control Plane 1: ./data/raft/node-1.db
Control Plane 2: ./data/raft/node-2.db
Control Plane 3: ./data/raft/node-3.db


Estas rutas son ejemplos de organización. Deben adaptarse al constructor real del almacenamiento.

No se debe utilizar una base de datos compartida para almacenar el estado local de los tres participantes.
### Transporte
El transporte debe conocer cómo resolver cada peer_id a su dirección HTTP.

Ejemplo conceptual:
```
transport = RaftHttpTransport(
    # Configuración de las direcciones de los peers.
)
```

La correspondencia debe ser coherente:
- node-1 debe poder comunicarse con node-2 y node-3.
- node-2 debe poder comunicarse con node-1 y node-3.
- node-3 debe poder comunicarse con node-1 y node-2.
El transporte saliente y los endpoints receptores deben utilizar el mismo contrato RPC.

Los nombres y argumentos de los ejemplos de almacenamiento y transporte deben sustituirse por las firmas reales de los adaptadores disponibles en el repositorio.
6. Crear la instancia Raft
Una vez construidas las dependencias, se crea el participante local:

```
raft = RaftElection(
    config=config,
    store=store,
    transport=transport,
)
```

En este momento el objeto existe, pero todavía no ha comenzado su actividad asíncrona.

Cada Control Plane ejecuta este proceso en su propio proceso Python. No se crea una instancia compartida entre contenedores.
7. Conectar el participante al ciclo de vida de FastAPI
El participante debe iniciarse durante el arranque de la aplicación y detenerse durante su apagado.

El lifespan de FastAPI es el lugar adecuado para gestionar ese ciclo de vida.
```
from contextlib import asynccontextmanager
from fastapi import FastAPI

@asynccontextmanager
async def lifespan(app: FastAPI):
    raft = build_local_raft_participant()

    app.state.raft = raft

    await raft.start()

    try:
        yield
    finally:
        await raft.stop()


app = FastAPI(lifespan=lifespan)
```

`build_local_raft_participant()` representa una función local de composición de la aplicación que construye:
1. RaftConfig.
2. El almacenamiento.
3. El transporte HTTP.
4. RaftElection.
No es una API de Raft que se presuponga existente.

El orden de ejecución es importante:
1. Construir las dependencias.
2. Construir RaftElection.
3. Publicar la instancia local en app.state.
4. Ejecutar await raft.start().
5. Mantener la aplicación activa.
6. Ejecutar await raft.stop() al cerrar.
Si el arranque de Raft falla, la aplicación debe fallar al iniciar en lugar de continuar como si el participante estuviera operativo.