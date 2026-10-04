# P14 · PROYECTO FINAL

# Orquestador de trabajos en clúster

## Descripción

Un orquestador intenta continuamente que el estado observado coincida con una configuración deseada. Los nodos entran y salen, los procesos fallan, los recursos son limitados y los usuarios cambian el número de instancias deseadas.

## Objetivo general

Construir un orquestador donde los clientes envíen trabajos con carga ejecutable, cantidad deseada de instancias, requisitos de recursos y restricciones opcionales de ubicación.

## Funcionalidades y alcance

- Registro de nodos trabajadores y de su capacidad.
- Definición explícita de estado deseado y estado observado.
- Planificación de tareas según recursos.
- Inicio y detención de instancias.
- Observación de salud.
- Detección de caída de nodos.
- Replanificación de cargas.
- Bucles de reconciliación para aproximar el estado real al estado deseado.
- Persistencia adecuada del estado del plano de control.

## Referencias para comparación arquitectónica

- Kubernetes: comparación moderna para plano de control, trabajadores, scheduler y controladores.
- Nomad: comparación compacta para trabajos, clientes, servidores y asignaciones.
- Slurm: comparación de HPC para asignación de recursos y planificación de trabajos en cola.