# P14 · FINAL PROJECT

# Cluster Job Orchestrator

## Description

An orchestrator continuously attempts to make the observed state match a desired configuration. Nodes join and leave, processes fail, resources are limited, and users change the desired number of instances.

## General Objective

Build an orchestrator where clients submit jobs with executable payloads, a desired number of instances, resource requirements, and optional placement constraints.

## Features and Scope

* Registration of worker nodes and their capacity.
* Explicit definition of desired state and observed state.
* Task scheduling based on resources.
* Starting and stopping instances.
* Health monitoring.
* Detection of node failures.
* Workload rescheduling.
* Reconciliation loops to bring the actual state closer to the desired state.
* Appropriate persistence of control-plane state.

## References for Architectural Comparison

* Kubernetes: modern comparison for the control plane, workers, scheduler, and controllers.
* Nomad: compact comparison for jobs, clients, servers, and allocations.
* Slurm: HPC comparison for resource allocation and queued job scheduling.