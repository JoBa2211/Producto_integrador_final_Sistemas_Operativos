from core.process import ProcessControlBlock, ProcessState
from core.resource import ResourcePool
from core.scheduler import Scheduler, SchedulingAlgorithm
from core.shared_memory import SharedMemoryManager


def run_shared_memory_demo(
    memory: ResourcePool | None = None,
    scheduler: Scheduler | None = None,
    processes: list[ProcessControlBlock] | None = None,
) -> None:
    """Muestra dos procesos compitiendo por una unica region compartida."""
    memory = memory or ResourcePool()
    scheduler = scheduler or Scheduler(
        SchedulingAlgorithm.ROUND_ROBIN,
        quantum_ms=4,
        event_logger=memory.event_logger,
    )
    manager = scheduler.shared_memory_manager
    if manager is None:
        manager = SharedMemoryManager(memory)
        scheduler.shared_memory_manager = manager
    elif manager.resources is not memory:
        raise ValueError("El planificador y el administrador usan otra RAM.")

    producer = ProcessControlBlock(
        name="Productor-demo",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=256 * 1024 * 1024,
    )
    consumer = ProcessControlBlock(
        name="Consumidor-demo",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=256 * 1024 * 1024,
    )

    memory.request_memory(producer)
    region = manager.create_region(
        name="Buffer-demo",
        size_bytes=128 * 1024 * 1024,
        creator=producer,
        start_ms=0,
        end_ms=4,
    )
    manager.associate_process(
        consumer,
        region.region_id,
        start_ms=0,
        end_ms=4,
    )
    scheduler.enqueue(producer)
    arrival_time_ms = scheduler.current_time_ms + 1
    scheduler.schedule_arrival(consumer, arrival_time_ms)
    if processes is None:
        processes = []
    processes.extend((producer, consumer))

    print("\nDemostracion de memoria compartida")
    print(
        f"Ambos procesos usan la region {region.region_id} ({region.name}), "
        f"reservada una sola vez en {region.start_address} B."
    )
    print(
        f"PID {producer.pid} ({producer.name}) inicia primero. "
        f"PID {consumer.pid} ({consumer.name}) llegara en 1 ms y entonces "
        "intentara tomar el semaforo."
    )
    print("Ambos tienen configurado el uso entre los ms 0 y 4 de su CPU.")
    if scheduler.algorithm is SchedulingAlgorithm.ROUND_ROBIN:
        print(
            f"Round Robin usa un quantum de {scheduler.quantum_ms} ms; "
            "si la region esta ocupada, el proceso queda esperando."
        )
    else:
        print(
            f"Se usa {scheduler.algorithm.value}; si la region esta ocupada, "
            "el proceso queda esperando."
        )
    print(memory.list_memory_blocks())
    print_memory = _memory_printer(memory, scheduler, processes)
    print_memory()

    while scheduler.has_work:
        for arriving_process in scheduler.admit_due_arrivals():
            memory.request_memory(arriving_process)
            scheduler.enqueue(arriving_process)
            if not manager.try_acquire(arriving_process):
                owner_pid = manager.regions[region.region_id].owner_pid
                owner = manager.processes.get(owner_pid)
                owner_name = (
                    f"PID {owner.pid} ({owner.name})"
                    if owner is not None
                    else "otro proceso"
                )
                print(
                    f"PID {arriving_process.pid} ({arriving_process.name}) "
                    f"llego a los {scheduler.current_time_ms} ms e intento "
                    f"tomar el semaforo de la region {region.region_id}, "
                    f"pero esta ocupado por {owner_name}. El intento quedo "
                    "registrado en el log y el proceso espera."
                )
                scheduler.block_for_shared_memory(arriving_process)

        execution = scheduler.run_next()
        if execution is None:
            if scheduler.pending_arrivals:
                idle_ms = scheduler.advance_to_next_arrival()
                print(
                    f"CPU inactivo durante {idle_ms} ms hasta la llegada "
                    "del siguiente proceso."
                )
                continue
            print(
                "La CPU no tiene procesos listos; quedan procesos esperando "
                "la region compartida."
            )
            break

        process = execution.process
        if process.state.value != "Esperando":
            print(
                f"PID {process.pid} ({process.name}) ejecuto "
                f"{execution.executed_ms} ms; tiempo de CPU acumulado: "
                f"{process.cpu_burst_ms - process.remaining_cpu_ms} ms."
            )
        if execution.shared_region_id is not None:
            start_ms = execution.shared_use_start_ms
            end_ms = execution.shared_use_end_ms
            if start_ms is None or end_ms is None:
                raise RuntimeError(
                    "Falta el intervalo de uso de la region compartida."
                )
            planned_ms = end_ms - start_ms
            elapsed_cpu_ms = process.cpu_burst_ms - process.remaining_cpu_ms
            total_used_ms = min(max(elapsed_cpu_ms - start_ms, 0), planned_ms)
            remaining_shared_ms = planned_ms - total_used_ms
            if execution.shared_memory_used_ms or remaining_shared_ms:
                print(
                    f"PID {process.pid} ({process.name}) "
                    f"{'uso' if execution.shared_memory_used_ms else 'tiene programado usar'} "
                    f"la RAM compartida {execution.shared_region_id} "
                    f"({execution.shared_region_name or 'sin nombre'}) durante "
                    f"{planned_ms} ms de CPU (intervalo {start_ms}-{end_ms} ms); "
                    f"en este turno: {execution.shared_memory_used_ms} ms usados, "
                    f"{remaining_shared_ms} ms restantes."
                )

        print_memory()

        if execution.completed:
            print(
                f"PID {process.pid} termino y se libero su memoria privada."
            )
            memory.release_memory(process)

    print("\nEstado final de la memoria:")
    print(memory.draw_memory())
    if region.region_id not in manager.regions:
        print(
            "La region compartida se libero porque ya no quedaban procesos "
            "asociados."
        )


def _memory_printer(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
):
    """Devuelve una funcion que imprime RAM con propietario y suspendidos."""
    def print_state() -> None:
        remaining_cpu_ms = {
            process.pid: process.remaining_cpu_ms
            for process in processes
        }
        suspended_pids = {
            process.pid
            for process in processes
            if process.state.value == "Suspendido"
        }
        shared_process_status = {}
        for process in processes:
            if process.shared_region_id is None:
                continue
            if process.shared_region_active:
                status = f"USANDO COMPARTIDA {process.shared_region_id}"
            elif process.state.value == "Esperando":
                status = f"ESPERANDO COMPARTIDA {process.shared_region_id}"
            elif process.state is ProcessState.NEW:
                status = f"PROGRAMADO COMPARTIDA {process.shared_region_id}"
            else:
                status = f"ASOCIADO A COMPARTIDA {process.shared_region_id}"
            shared_process_status[process.pid] = status
        print(
            memory.draw_memory(
                remaining_cpu_ms=remaining_cpu_ms,
                suspended_pids=suspended_pids,
                shared_process_status=shared_process_status,
            )
        )

    return print_state
