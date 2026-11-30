from core.process import ProcessControlBlock, ProcessState
from core.resource import ResourcePool
from core.scheduler import Scheduler
from core.shared_memory import SharedMemoryManager
from ui.cli import print_error


def add_demonstration_programs(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
) -> list[ProcessControlBlock]:
    """Agrega ejemplos de las funciones principales al simulador."""
    manager = scheduler.shared_memory_manager
    if manager is None:
        raise RuntimeError("No se inicializo el administrador de regiones.")
    if manager.resources is not memory:
        raise RuntimeError("El planificador y el administrador usan otra RAM.")

    sender = ProcessControlBlock(
        name="Demo-Emisor",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    recipient = ProcessControlBlock(
        name="Demo-Receptor",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    sender.configure_scheduled_message(
        recipient.pid,
        "Mensaje de demostracion recibido.",
        after_cpu_ms=6,
    )

    producer = ProcessControlBlock(
        name="Demo-Productor",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    consumer = ProcessControlBlock(
        name="Demo-Consumidor",
        priority=2,
        cpu_burst_ms=8,
        memory_bytes=16 * 1024 * 1024,
    )
    shared_region = manager.create_region(
        name="Demo-Buffer-compartido",
        size_bytes=4 * 1024 * 1024,
        creator=producer,
        start_ms=0,
        end_ms=4,
    )
    manager.associate_process(
        consumer,
        shared_region.region_id,
        start_ms=0,
        end_ms=4,
    )

    valid_access = ProcessControlBlock(
        name="Demo-Acceso-valido",
        priority=3,
        cpu_burst_ms=4,
        memory_bytes=128,
    )
    valid_access.configure_memory_access(0, 8)

    invalid_access = ProcessControlBlock(
        name="Demo-Acceso-fuera-limite",
        priority=3,
        cpu_burst_ms=4,
        memory_bytes=100,
    )
    invalid_access.configure_memory_access(99, 2)

    impossible = ProcessControlBlock(
        name="Demo-RAM-imposible",
        priority=1,
        cpu_burst_ms=4,
        memory_bytes=memory.memory_bytes_total + 1,
    )

    added = [
        sender,
        recipient,
        producer,
        consumer,
        valid_access,
        invalid_access,
        impossible,
    ]
    processes.extend(added)

    descriptions = {
        sender.pid: f"enviara un mensaje a PID {recipient.pid} tras 6 ms de CPU",
        recipient.pid: "recibira el mensaje de demostracion",
        producer.pid: (
            f"comparte la region {shared_region.region_id} "
            f"({shared_region.name})"
        ),
        consumer.pid: (
            f"comparte la region {shared_region.region_id} "
            f"({shared_region.name})"
        ),
        valid_access.pid: "realizara un acceso valido dentro de su memoria",
        invalid_access.pid: (
            "intentara acceder fuera de su bloque y terminara por error"
        ),
        impossible.pid: "supera la capacidad total de RAM y sera rechazado",
    }

    print("\nAgregando programas demostrativos:")
    for process in added:
        if scheduler.event_logger is not None:
            scheduler.event_logger.record(
                "PROCESS_CREATED",
                simulation_time_ms=scheduler.current_time_ms,
                process=process,
                details={
                    "priority": process.priority,
                    "cpu_burst_ms": process.cpu_burst_ms,
                    "memory_bytes": process.memory_bytes,
                    "memory_access_size_bytes": (
                        process.memory_access_size_bytes
                    ),
                    "memory_access_offset_bytes": (
                        process.memory_access_offset_bytes
                    ),
                    "shared_region_id": process.shared_region_id,
                    "message_recipient_pid": process.message_recipient_pid,
                    "message_after_cpu_ms": process.message_after_cpu_ms,
                    "source": "demonstration",
                },
            )
        print(
            f"PID {process.pid} ({process.name}): "
            f"{descriptions[process.pid]}."
        )

    if scheduler.event_logger is not None:
        scheduler.event_logger.record(
            "PROCESS_MESSAGE_SCHEDULED",
            simulation_time_ms=scheduler.current_time_ms,
            process=sender,
            details={
                "recipient_pid": recipient.pid,
                "recipient_name": recipient.name,
                "sender_cpu_ms": sender.message_after_cpu_ms or 0,
                "content": sender.message_content or "",
                "source": "demonstration",
            },
        )

    for process in added:
        scheduler.schedule_arrival(process, scheduler.current_time_ms)

    for process in scheduler.admit_due_arrivals():
        admitted = scheduler.admit_arrived_process(process)
        if admitted is True:
            print(
                f"PID {process.pid} ({process.name}) obtuvo RAM y fue "
                "agregado a listos."
            )
        elif admitted is None:
            print_error(
                f"ERROR: PID {process.pid} ({process.name}) no puede "
                f"ejecutarse. Causa: {process.termination_detail}"
            )
        else:
            print(
                f"PID {process.pid} ({process.name}) no encontro un bloque "
                "contiguo suficiente y permanece en espera."
            )

    active_count = sum(
        process.state is not ProcessState.TERMINATED
        for process in added
    )
    print(
        f"\nSe prepararon {len(added)} procesos demostrativos; "
        f"{active_count} siguen activos o esperando y "
        f"{len(added) - active_count} terminaron por error de admision."
    )
    print(memory.draw_memory())
    print(memory.list_memory_blocks())
    return added
