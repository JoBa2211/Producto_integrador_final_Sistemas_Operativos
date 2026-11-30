import os
import sys
from decimal import Decimal, InvalidOperation
from typing import Callable, TextIO

from core.event_log import EventLogger
from core.process import ProcessControlBlock, ProcessState
from core.resource import ResourcePool
from core.scheduler import ExecutionSlice, Scheduler, SchedulingAlgorithm
from core.simulator import (
    ArrivalAdmission,
    ExecutionTurn,
    Simulator,
    TurnCompletion,
)


_RED = "\033[31m"
_RESET = "\033[0m"


def print_error(message: str, *, file: TextIO | None = None) -> None:
    """Imprime un error en rojo cuando la salida admite colores."""
    output = file if file is not None else sys.stdout
    if output.isatty() and "NO_COLOR" not in os.environ:
        print(f"{_RED}{message}{_RESET}", file=output)
    else:
        print(message, file=output)


def choose_action(
    has_execution_work: bool,
    has_pending_programs: bool = False,
) -> str:
    """Muestra el menu principal y devuelve la accion elegida."""
    while True:
        print("\n¿Que deseas hacer?")
        print("1. Agregar un proceso (no ejecuta procesos)")
        print("2. Ejecutar una vez")
        print("3. Ejecutar todos los procesos pendientes")
        print("4. Suspender, reanudar o terminar un proceso")
        print("5. Casos demostrativos")
        print("6. Agregar programas demostrativos")
        print("7. Mostrar procesos activos")
        print("8. Mostrar bloques de RAM")
        print("9. Consultar log de eventos")
        if has_pending_programs:
            print("10. Ver programas pendientes (opcional)")
        print("0. Salir")
        choice = input("Opcion: ").strip()

        if choice == "1":
            return "add"
        if choice == "2":
            if has_execution_work:
                return "next"
            print("No hay procesos listos ni llegadas programadas.")
        elif choice == "3":
            if has_execution_work:
                return "all"
            print("No hay procesos listos ni llegadas programadas.")
        elif choice == "4":
            return "manage"
        elif choice == "5":
            return "demos"
        elif choice == "6":
            return "add_demo_programs"
        elif choice == "7":
            return "list_active"
        elif choice == "8":
            return "show_memory_map"
        elif choice == "9":
            return "show_event_log"
        elif choice == "10" and has_pending_programs:
            return "list_pending"
        elif choice == "0":
            return "exit"
        else:
            print_error("Opcion no valida.")


def display_event_log(event_logger: EventLogger) -> None:
    """Muestra todos los eventos guardados en el archivo."""
    events = event_logger.read_events()
    if not events:
        print("\nEl log de eventos esta vacio.")
        return

    print(f"\nTodos los eventos (archivo: {event_logger.file_path}):")
    for event in events:
        process_text = (
            f" | PID {event['pid']} ({event['proceso']})"
            if event["pid"] is not None
            else ""
        )
        print(
            f"{event['secuencia']:04d} | {event['fecha_hora']} | "
            f"t={event['tiempo_simulado_ms']} ms | {event['evento']}"
            f"{process_text} | {event['detalles']}"
        )


def print_memory_state(
    memory: ResourcePool,
    scheduler: Scheduler,
    processes: list[ProcessControlBlock],
    cpu_pid: int | None = None,
    cpu_used_ms: int | None = None,
) -> None:
    """Prepara y muestra el diagrama actual de la RAM."""
    remaining_cpu_ms = None
    if scheduler.algorithm in {
        SchedulingAlgorithm.ROUND_ROBIN,
        SchedulingAlgorithm.PRIORITY,
    }:
        remaining_cpu_ms = {
            process.pid: process.remaining_cpu_ms
            for process in processes
        }
    else:
        cpu_pid = None
        cpu_used_ms = None
    suspended_pids = {
        process.pid
        for process in processes
        if process.state is ProcessState.SUSPENDED
    }
    shared_process_status = {}
    for process in processes:
        if process.shared_region_id is None:
            continue
        if process.shared_region_active:
            status = f"USANDO COMPARTIDA {process.shared_region_id}"
        elif process.pid in scheduler.memory_waiting_processes:
            status = f"ESPERANDO RAM {process.shared_region_id}"
        elif process.state is ProcessState.WAITING:
            status = f"ESPERANDO COMPARTIDA {process.shared_region_id}"
        else:
            status = f"ASOCIADO A COMPARTIDA {process.shared_region_id}"
        shared_process_status[process.pid] = status
    print(
        memory.draw_memory(
            remaining_cpu_ms,
            cpu_pid,
            cpu_used_ms,
            suspended_pids,
            shared_process_status,
        )
    )


def display_active_processes(
    processes: list[ProcessControlBlock],
    memory: ResourcePool,
    scheduler: Scheduler,
) -> int:
    """Muestra procesos no terminados, incluyendo los que esperan su llegada."""
    active_processes = [
        process
        for process in processes
        if process.state is not ProcessState.TERMINATED
    ]
    if not active_processes:
        print("\nNo hay procesos activos.")
        return 0

    pending_arrivals = {
        process.pid: arrival_time
        for arrival_time, _, process in scheduler.pending_arrivals
    }
    pending_arrivals.update(
        (pid, scheduler.current_time_ms)
        for pid in scheduler.suspended_pending_processes
    )
    headers = [
        "PID",
        "Programa",
        "Estado",
        "Prio",
        "CPU restante",
        "RAM",
        "Direccion",
        "Compartida",
        "Acceso",
    ]
    rows = []
    for process in active_processes:
        if process.pid in memory.memory_allocations:
            start, limit = memory.get_process_memory_bounds(process)
            ram = f"{process.memory_bytes / (1024 * 1024):g} MB"
            address_range = f"{start}-{limit - 1}"
        elif process.pid in scheduler.memory_waiting_processes:
            ram = "esperando"
            address_range = "sin bloque"
        elif process.pid in pending_arrivals:
            ram = "pendiente"
            address_range = (
                "suspendido"
                if process.pid in scheduler.suspended_pending_processes
                else f"llega {pending_arrivals[process.pid]} ms"
            )
        else:
            ram = f"{process.memory_bytes / (1024 * 1024):g} MB"
            address_range = "sin bloque"

        if process.shared_region_id is not None:
            shared_status = (
                "usando"
                if process.shared_region_active
                else "espera RAM"
                if process.pid in scheduler.memory_waiting_processes
                else "esperando"
                if process.state is ProcessState.WAITING
                else "asociado"
            )
            shared_memory = (
                f"R{process.shared_region_id} {shared_status} "
                f"({process.shared_use_start_ms}-"
                f"{process.shared_use_end_ms} ms)"
            )
        else:
            shared_memory = "-"

        if process.memory_access_size_bytes is not None:
            access_status = (
                f"{process.memory_access_address} B"
                if process.memory_access_checked
                else "pendiente"
            )
            access = (
                f"desde {process.memory_access_offset_bytes:+} B, "
                f"{process.memory_access_size_bytes} B "
                f"solicitados; {access_status}"
            )
        else:
            access = "-"

        rows.append(
            [
                str(process.pid),
                process.name,
                process.state.value,
                str(process.priority),
                f"{process.remaining_cpu_ms}/{process.cpu_burst_ms} ms",
                ram,
                address_range,
                shared_memory,
                access,
            ]
        )

    widths = [
        max(len(headers[column]), *(len(row[column]) for row in rows))
        for column in range(len(headers))
    ]
    divider = "+-" + "-+-".join("-" * width for width in widths) + "-+"

    def format_row(values: list[str]) -> str:
        return "| " + " | ".join(
            value.ljust(widths[index])
            for index, value in enumerate(values)
        ) + " |"

    print("\nProcesos activos:")
    print(divider)
    print(format_row(headers))
    print(divider)
    for row in rows:
        print(format_row(row))
    print(divider)
    return len(active_processes)


def display_pending_programs(scheduler: Scheduler) -> int:
    """Muestra PID, nombre y RAM de procesos pendientes de admision."""
    pending = [
        (arrival_time, process)
        for arrival_time, _, process in scheduler.pending_arrivals
        if process.state is not ProcessState.TERMINATED
    ]
    pending.extend(
        (scheduler.current_time_ms, process)
        for process in scheduler.memory_waiting_processes.values()
        if process.state is not ProcessState.TERMINATED
    )
    pending.extend(
        (scheduler.current_time_ms, process)
        for process in scheduler.suspended_pending_processes.values()
        if process.state is not ProcessState.TERMINATED
    )
    if not pending:
        print("\nNo hay programas pendientes.")
        return 0

    pending.sort(key=lambda item: (item[0], item[1].pid))
    headers = ("PID", "Programa", "RAM solicitada")
    rows = [
        (
            str(process.pid),
            process.name,
            f"{process.memory_bytes / (1024 * 1024):g} MB",
        )
        for _, process in pending
    ]
    widths = [
        max(len(headers[index]), *(len(row[index]) for row in rows))
        for index in range(len(headers))
    ]
    divider = "+-" + "-+-".join("-" * width for width in widths) + "-+"
    print("\nProgramas pendientes:")
    print(divider)
    print(
        "| "
        + " | ".join(headers[index].ljust(widths[index]) for index in range(3))
        + " |"
    )
    print(divider)
    for row in rows:
        print(
            "| "
            + " | ".join(
                row[index].ljust(widths[index])
                for index in range(3)
            )
            + " |"
        )
    print(divider)
    return len(pending)


def manage_processes(simulator: Simulator) -> None:
    """Solicita una accion de gestion y muestra el estado actualizado."""
    scheduler = simulator.scheduler
    while True:
        print("\nGestion de procesos:")
        print("1. Suspender un proceso listo o pendiente")
        print("2. Reanudar un proceso suspendido (intenta iniciar ahora)")
        print("3. Terminar un proceso")
        print("0. Volver")
        choice = input("Opcion: ").strip()
        if choice == "0":
            print_memory_state(simulator.memory, scheduler, simulator.processes)
            return
        actions = {"1": "suspend", "2": "resume", "3": "terminate"}
        action = actions.get(choice)
        if action is None:
            print_error("Opcion no valida.")
            continue

        candidates = simulator.processes_available_for_management(action)
        if not candidates:
            print_error("No hay procesos disponibles para esa accion.")
            continue

        print("\nProcesos disponibles:")
        for process in candidates:
            print(f"PID {process.pid}: {process.name} - {process.state.value}")

        try:
            pid = int(input("PID del proceso (0 para volver): ").strip())
        except ValueError:
            print_error("El PID debe ser un numero.")
            continue
        if pid == 0:
            continue

        process = next(
            (candidate for candidate in candidates if candidate.pid == pid),
            None,
        )
        if process is None:
            print_error("El PID no corresponde a un proceso disponible.")
            continue

        status, admitted_processes = simulator.manage_process(action, process)
        if status == "suspended_pending":
            print(
                f"PID {process.pid} suspendido; se pauso su llegada o "
                "espera de RAM y no tiene proceso de admision activo."
            )
        elif status == "suspended":
            print(
                f"PID {process.pid} suspendido. Conserva su RAM; "
                "si tenia bloqueada una region compartida, la conserva."
            )
        elif status == "ready":
            print(
                f"PID {process.pid} reanudado e iniciado ahora; "
                "se agrego a listos."
            )
        elif status == "waiting_memory":
            print(
                f"PID {process.pid} reanudado, pero aun espera RAM; "
                "se admitira cuando haya un bloque suficiente."
            )
        else:
            print(
                f"PID {process.pid} terminado. Causa: "
                f"{process.exit_reason.value}."
            )
        for admitted in admitted_processes:
            print(
                f"PID {admitted.pid} ({admitted.name}) fue admitido: ya hay "
                "suficiente RAM y se agrego a listos."
            )
        print_memory_state(simulator.memory, scheduler, simulator.processes)


def run_demonstrations(
    simulator: Simulator,
    demos: dict[
        str,
        Callable[[ResourcePool, Scheduler, list[ProcessControlBlock]], None],
    ],
) -> None:
    """Presenta el menu de demos y delega su coordinacion al simulador."""
    while True:
        print("\nCasos demostrativos:")
        print("1. Memoria compartida")
        print("2. Acceso dentro/fuera de los limites de memoria")
        print("3. Solicitud de RAM superior a la capacidad del sistema")
        print("4. Comunicacion entre procesos mediante mensajes")
        print("0. Volver")
        choice = input("Opcion: ").strip()
        if choice == "0":
            return
        demo = demos.get(choice)
        if demo is None:
            print_error("Opcion no valida. Elige 1, 2, 3, 4 o 0.")
            continue

        answer = input(
            "Se terminaran los procesos activos y se limpiara la RAM principal. "
            "¿Continuar? (s/n): "
        ).strip().lower()
        if answer not in {"s", "si", "sí"}:
            simulator.cancel_demonstration()
            print("Demostracion cancelada; los procesos y la RAM no cambiaron.")
            continue

        simulator.prepare_demonstration()
        print("Procesos terminados; RAM principal liberada.")
        demo_scheduler = simulator.create_demo_scheduler()
        try:
            demo(simulator.memory, demo_scheduler, simulator.processes)
        finally:
            simulator.finish_demonstration(demo_scheduler)


def create_process_interactive(simulator: Simulator) -> ProcessControlBlock | None:
    """Solicita la configuracion en consola y pide al simulador crear el proceso."""
    scheduler = simulator.scheduler
    while True:
        name = input("Nombre del proceso (o 'q' para cancelar): ").strip()
        if name.lower() == "q":
            print("Creacion cancelada.")
            return None

        process: ProcessControlBlock | None = None
        try:
            priority = int(input("Prioridad (0-9; 0 es la mas alta): ").strip())
            cpu_burst_ms = int(input("Tiempo de CPU en milisegundos: ").strip())
            memory_bytes = read_memory_mb_as_bytes()
            process = simulator.create_process(
                name,
                priority,
                cpu_burst_ms,
                memory_bytes,
            )
            configure_process_memory_access(process, simulator)
            configure_process_shared_memory(process, simulator)
            configure_process_message(process, simulator)
            delay_ms = read_non_negative_int(
                "Retraso de llegada desde ahora (ms; 0 = inmediato): "
            )
            admissions = simulator.register_process(process, delay_ms)
            arrival_time_ms = scheduler.current_time_ms + delay_ms
            display_arrival_admissions(admissions)
            if delay_ms:
                print(
                    f"PID {process.pid} programado para agregarse a listos "
                    f"en {arrival_time_ms} ms (dentro de {delay_ms} ms)."
                )
            if process.shared_region_id is not None:
                print(
                    f"Usara la region compartida "
                    f"{process.shared_region_id} entre "
                    f"{process.shared_use_start_ms} y "
                    f"{process.shared_use_end_ms} ms de su tiempo de CPU."
                )
            print_memory_state(
                simulator.memory,
                scheduler,
                simulator.processes,
            )
            return process
        except ValueError as error:
            simulator.abort_process_creation(process, error)
            print_error(f"No se pudo crear el proceso: {error}")
            print("Vuelve a ingresar sus datos o escribe 'q' para cancelar.")


def configure_process_memory_access(
    process: ProcessControlBlock,
    simulator: Simulator,
) -> None:
    """Solicita posicion relativa y tamano del acceso automatico."""
    scheduler = simulator.scheduler
    while True:
        print("\nAcceso automatico a memoria al iniciar la ejecucion:")
        try:
            offset_bytes = int(
                input(
                    "Posicion inicial relativa dentro del bloque "
                    "(byte, desde 0; puede ser negativa): "
                ).strip()
            )
            size_bytes = read_positive_int(
                "Cantidad de bytes que intentara leer/escribir: "
            )
            process.configure_memory_access(offset_bytes, size_bytes)
            print(
                f"El simulador comprobara si el rango relativo "
                f"{offset_bytes}-{offset_bytes + size_bytes - 1} B cabe "
                f"en los {process.memory_bytes} bytes asignados."
            )
            return
        except ValueError as error:
            scheduler.record_event(
                "PROCESS_CONFIGURATION_FAILED",
                process,
                {
                    "configuration": "memory_access",
                    "reason": str(error),
                },
            )
            print_error(f"Valor no valido: {error}")


def configure_process_shared_memory(
    process: ProcessControlBlock,
    simulator: Simulator,
) -> None:
    """Pregunta si se asocia a una region compartida nueva o existente."""
    while True:
        answer = input("¿Usara memoria compartida? (s/n): ").strip().lower()
        if answer in {"n", "no"}:
            return
        if answer in {"s", "si", "sí"}:
            break
        print_error("Responde s o n.")

    manager = simulator.shared_memory
    regions = manager.list_regions()
    if regions:
        print("\nRegiones compartidas disponibles:")
        for region in regions:
            print(
                f"ID {region.region_id}: {region.name} | "
                f"Direccion: {region.start_address} B | "
                f"Tamano: {region.size_bytes} B | "
                f"Participantes: "
                f"{', '.join(f'PID {pid}' for pid in sorted(region.participants))} | "
                + (
                    f"En uso por PID {region.owner_pid}"
                    if region.owner_pid is not None
                    else "Disponible"
                )
            )
        print("1. Crear una region nueva")
        print("2. Usar una region compartida existente")
        choice = input("Opcion: ").strip()
        if choice not in {"1", "2"}:
            raise ValueError("Elige 1 para crear o 2 para usar una region.")
    else:
        print("Todavia no hay regiones compartidas; se creara una nueva.")
        choice = "1"

    start_ms, end_ms = read_shared_interval(process)
    if choice == "1":
        name = input("Nombre de la nueva region compartida: ").strip()
        size_mb = read_positive_int("Tamano de la region en MB: ")
        region = manager.create_region(
            name,
            size_mb * 1024 * 1024,
            process,
            start_ms,
            end_ms,
        )
        print(
            f"Creada region compartida {region.region_id} ({region.name}) "
            f"en la direccion {region.start_address} B."
        )
        return

    region_id = read_positive_int("ID de la region que quieres usar: ")
    region = manager.associate_process(
        process,
        region_id,
        start_ms,
        end_ms,
    )
    print(
        f"PID {process.pid} asociado a la region {region.region_id} "
        f"({region.name}) en {region.start_address} B."
    )


def configure_process_message(
    process: ProcessControlBlock,
    simulator: Simulator,
) -> None:
    """Permite programar un mensaje a un proceso creado previamente."""
    scheduler = simulator.scheduler
    recipients = [
        candidate
        for candidate in simulator.processes
        if candidate.state is not ProcessState.TERMINATED
    ]
    if not recipients:
        print("No hay otros programas existentes para elegir como destinatario.")
        return

    while True:
        answer = input("¿Programara un mensaje para otro programa? (s/n): ")
        normalized = answer.strip().lower()
        if normalized in {"n", "no"}:
            return
        if normalized in {"s", "si", "sí"}:
            break
        print_error("Responde s o n.")

    print("\nProgramas disponibles como destinatarios:")
    for recipient in recipients:
        print(
            f"PID {recipient.pid} | {recipient.name} | "
            f"{recipient.state.value}"
        )

    while True:
        recipient_pid = read_positive_int("Escribe el PID destinatario: ")
        recipient = next(
            (candidate for candidate in recipients if candidate.pid == recipient_pid),
            None,
        )
        if recipient is not None:
            break
        print_error("Ese PID no aparece en la lista de programas disponibles.")

    send_at_cpu_ms = read_positive_int(
        "¿Despues de cuantos ms de CPU enviara el mensaje?: "
    )
    while send_at_cpu_ms > process.cpu_burst_ms:
        print_error(
            f"El envio debe ocurrir como maximo en "
            f"{process.cpu_burst_ms} ms de CPU."
        )
        send_at_cpu_ms = read_positive_int(
            "¿Despues de cuantos ms de CPU enviara el mensaje?: "
        )
    content = input("Contenido del mensaje: ")
    process.configure_scheduled_message(
        recipient.pid,
        content,
        send_at_cpu_ms,
    )
    scheduler.record_event(
        "PROCESS_MESSAGE_SCHEDULED",
        process,
        {
            "recipient_pid": recipient.pid,
            "recipient_name": recipient.name,
            "sender_cpu_ms": send_at_cpu_ms,
            "content": process.message_content or "",
        },
    )
    print(
        f"Mensaje programado para PID {recipient.pid} "
        f"({recipient.name}) al acumular {send_at_cpu_ms} ms de CPU."
    )


def display_turn_execution(turn: ExecutionTurn, simulator: Simulator) -> None:
    """Muestra las llegadas y resultados de ejecucion de un turno."""
    scheduler = simulator.scheduler
    for attempt in turn.attempts:
        display_arrival_admissions(attempt.arrivals_before_execution)
        if attempt.idle_ms is not None:
            print(
                f"CPU inactivo durante {attempt.idle_ms} ms "
                "hasta la siguiente llegada."
            )
        display_arrival_admissions(attempt.arrivals_after_idle)

        execution = attempt.execution
        if execution is None:
            if scheduler.last_blocked_pids:
                print(
                    "Procesos esperando por una region compartida: "
                    + ", ".join(
                        f"PID {pid}" for pid in scheduler.last_blocked_pids
                    )
                )
            elif scheduler.memory_waiting_processes:
                print(
                    "No hay procesos listos: algunos esperan un bloque "
                    "contiguo suficiente de RAM. Puedes liberar RAM o "
                    "gestionar esos procesos."
                )
            elif scheduler.algorithm is SchedulingAlgorithm.PRIORITY:
                print("No hay procesos que se puedan ejecutar.")
            else:
                print("No hay procesos pendientes para ejecutar.")
            continue

        process = execution.process
        _display_execution_messages(execution)
        if attempt.continued_after_shared_wait:
            _report_shared_memory_wait(
                scheduler,
                process,
                attempt.shared_memory_owner,
            )

    execution = turn.execution
    if execution is None:
        return

    process = execution.process
    if execution.blocked_process_pids:
        _report_shared_memory_wait(scheduler, process)
    if execution.memory_access_valid is not False:
        print(
            f"PID {process.pid} ({process.name}) ejecuto "
            f"{execution.executed_ms} ms; restante: "
            f"{process.remaining_cpu_ms} ms."
        )
    if execution.shared_region_id is not None:
        start_ms = execution.shared_use_start_ms
        end_ms = execution.shared_use_end_ms
        if start_ms is None or end_ms is None:
            raise RuntimeError(
                "Falta el intervalo de uso de la region compartida."
            )
        planned_ms = end_ms - start_ms
        cpu_elapsed_ms = process.cpu_burst_ms - process.remaining_cpu_ms
        total_used_ms = min(max(cpu_elapsed_ms - start_ms, 0), planned_ms)
        remaining_shared_ms = planned_ms - total_used_ms
        region_name = execution.shared_region_name or str(
            execution.shared_region_id
        )
        if execution.shared_memory_used_ms or remaining_shared_ms:
            print(
                f"PID {process.pid} ({process.name}) "
                f"{'uso' if execution.shared_memory_used_ms else 'tiene programado usar'} "
                f"la RAM compartida {execution.shared_region_id} "
                f"({region_name}) durante {planned_ms} ms de CPU "
                f"(intervalo {start_ms}-{end_ms} ms); "
                f"en este turno: {execution.shared_memory_used_ms} ms usados, "
                f"{remaining_shared_ms} ms restantes."
            )
    if execution.interrupted_by_arrival:
        print("La rafaga se pauso para revisar la nueva llegada.")
    if process.state is ProcessState.WAITING:
        print(
            f"PID {process.pid} quedo esperando a que se libere "
            f"la region compartida {process.shared_region_id}."
        )

    if execution.completed:
        print(
            f"PID {process.pid} termino. Causa: "
            f"{process.exit_reason.value}; se libera su memoria."
        )
        if scheduler.algorithm in {
            SchedulingAlgorithm.ROUND_ROBIN,
            SchedulingAlgorithm.PRIORITY,
        }:
            print("Bloque de RAM usado durante este turno:")
            print_memory_state(
                simulator.memory,
                scheduler,
                simulator.processes,
                cpu_pid=process.pid,
                cpu_used_ms=execution.executed_ms,
            )


def display_turn_completion(
    turn: ExecutionTurn,
    completion: TurnCompletion,
    simulator: Simulator,
) -> None:
    """Muestra liberaciones, admisiones y el mapa final del turno."""
    execution = turn.execution
    if execution is None:
        return
    scheduler = simulator.scheduler
    if execution.completed:
        print("RAM despues de liberar el bloque:")
        for process in completion.memory_admitted:
            print(
                f"PID {process.pid} ({process.name}) fue admitido: ya hay "
                "suficiente RAM y se agrego a listos."
            )
        display_arrival_admissions(completion.arrivals)
        print_memory_state(simulator.memory, scheduler, simulator.processes)
        return

    process = execution.process
    if execution.interrupted_by_arrival:
        display_arrival_admissions(completion.arrivals)
        if scheduler.algorithm is SchedulingAlgorithm.PRIORITY:
            if scheduler.has_higher_priority_waiting(process.priority):
                print(
                    f"PID {process.pid} fue interrumpido por un proceso "
                    "de prioridad mas alta."
                )
            else:
                print(
                    f"PID {process.pid} conserva el CPU: ninguna llegada "
                    "tiene mayor prioridad."
                )
        else:
            print("Se admitieron las llegadas programadas en ese instante.")
    elif scheduler.algorithm is SchedulingAlgorithm.ROUND_ROBIN:
        print(f"PID {process.pid} conserva su bloque de RAM al volver a listos.")
    print_memory_state(
        simulator.memory,
        scheduler,
        simulator.processes,
        cpu_pid=process.pid,
        cpu_used_ms=execution.executed_ms,
    )


def _display_execution_messages(execution: ExecutionSlice) -> None:
    process = execution.process
    for message in execution.received_messages:
        print(
            f"PID {process.pid} ({process.name}) recibio de "
            f"PID {message.sender_pid} ({message.sender_name}) el mensaje "
            f"programado para los {message.sender_cpu_ms} ms de CPU: "
            f"{message.content}"
        )
    if execution.sent_message is not None:
        print(
            f"PID {process.pid} envio un mensaje a PID "
            f"{execution.sent_message.recipient_pid} "
            f"({execution.sent_message.recipient_name}) al completar "
            f"{execution.sent_message.sender_cpu_ms} ms de CPU."
        )
    elif execution.message_rejection is not None:
        print_error(
            f"PID {process.pid} no pudo enviar su mensaje: "
            f"{execution.message_rejection}"
        )
    if execution.memory_access_attempted:
        if execution.memory_access_valid:
            print(
                f"PID {process.pid} realizo su acceso automatico desde la "
                f"posicion relativa {process.memory_access_offset_bytes} B "
                f"(direccion fisica {execution.memory_access_address} B): "
                f"{execution.memory_access_address}-"
                f"{execution.memory_access_address + process.memory_access_size_bytes - 1} B "
                "dentro de su memoria asignada."
            )
        else:
            print_error(
                f"PID {process.pid} intento acceder "
                f"{process.memory_access_size_bytes} bytes desde la posicion "
                f"relativa {process.memory_access_offset_bytes} B "
                f"(direccion fisica {execution.memory_access_address} B), "
                "fuera de su "
                f"memoria asignada. {process.termination_detail}"
            )
            print_error("El acceso fallo antes de consumir tiempo de CPU.")


def display_arrival_admissions(
    admissions: tuple[ArrivalAdmission, ...],
) -> None:
    for admission in admissions:
        process = admission.process
        if admission.result is True:
            print(
                f"PID {process.pid} ({process.name}) llego a los "
                f"{admission.arrival_time_ms} ms, obtuvo RAM y fue agregado "
                "a listos."
            )
        elif admission.result is None:
            print_error(
                f"ERROR: PID {process.pid} ({process.name}) no puede "
                "ejecutarse porque su solicitud supera la RAM total. "
                f"Causa: {process.termination_detail}"
            )
        else:
            print(
                f"PID {process.pid} ({process.name}) llego a los "
                f"{admission.arrival_time_ms} ms, pero no hay un bloque "
                "contiguo suficiente de RAM. Permanece en espera."
            )


def _report_shared_memory_wait(
    scheduler: Scheduler,
    process: ProcessControlBlock,
    owner_description: str | None = None,
) -> None:
    if owner_description is None:
        manager = scheduler.shared_memory_manager
        region = (
            manager.regions.get(process.shared_region_id)
            if manager is not None and process.shared_region_id is not None
            else None
        )
        owner = (
            manager.processes.get(region.owner_pid)
            if manager is not None and region is not None
            else None
        )
        owner_description = (
            f"PID {owner.pid} ({owner.name})"
            if owner is not None
            else "otro proceso"
        )
    print(
        f"PID {process.pid} ({process.name}) intento tomar el semaforo de "
        f"la region compartida {process.shared_region_id}, pero esta ocupado "
        f"por {owner_description}. El intento quedo registrado en el log y "
        "el proceso espera."
    )


def choose_scheduler() -> tuple[SchedulingAlgorithm, int | None]:
    """Solicita la configuracion del algoritmo de planificacion."""
    while True:
        print("\nSelecciona el algoritmo para esta ejecucion:")
        print("1. FCFS")
        print("2. SJF (no apropiativo)")
        print("3. Round Robin")
        print("4. Prioridad (apropiativo)")
        choice = input("Opcion: ").strip()

        if choice == "1":
            return SchedulingAlgorithm.FCFS, None
        if choice == "2":
            return SchedulingAlgorithm.SJF, None
        if choice == "3":
            while True:
                try:
                    quantum_ms = int(input("Quantum de Round Robin (ms): ").strip())
                    if quantum_ms <= 0:
                        raise ValueError("El quantum debe ser mayor que cero.")
                    return SchedulingAlgorithm.ROUND_ROBIN, quantum_ms
                except ValueError as error:
                    print_error(f"Valor no valido: {error}")
        if choice == "4":
            return SchedulingAlgorithm.PRIORITY, None
        print_error("Opcion no valida. Elige 1, 2, 3 o 4.")


def read_non_negative_int(prompt: str) -> int:
    """Lee un entero no negativo, como el retraso de llegada de un proceso."""
    while True:
        try:
            value = int(input(prompt).strip())
            if value < 0:
                raise ValueError("El valor no puede ser negativo.")
            return value
        except ValueError as error:
            print_error(f"Valor no valido: {error}")


def read_memory_mb_as_bytes() -> int:
    """Lee memoria en MB y la convierte a un numero entero exacto de bytes."""
    while True:
        try:
            try:
                memory_mb = Decimal(input("Memoria solicitada en MB: ").strip())
            except InvalidOperation as error:
                raise ValueError("Ingresa una cantidad valida de MB.") from error
            if not memory_mb.is_finite() or memory_mb <= 0:
                raise ValueError("La memoria solicitada debe ser mayor que cero.")
            memory_bytes = memory_mb * 1024 * 1024
            if memory_bytes != memory_bytes.to_integral_value():
                raise ValueError(
                    "La cantidad en MB debe corresponder a un numero entero de bytes."
                )
            return int(memory_bytes)
        except ValueError as error:
            print_error(f"Valor no valido: {error}")


def read_positive_int(prompt: str) -> int:
    """Lee un entero estrictamente positivo."""
    while True:
        value = read_non_negative_int(prompt)
        if value > 0:
            return value
        print_error("El valor debe ser mayor que cero.")


def read_shared_interval(
    process: ProcessControlBlock,
) -> tuple[int, int]:
    """Lee un intervalo de uso de CPU contenido en la duracion del proceso."""
    while True:
        start_ms = read_non_negative_int(
            "Inicio del uso (ms de CPU acumulados del proceso): "
        )
        end_ms = read_positive_int("Fin del uso (ms de CPU acumulados): ")
        if start_ms < end_ms <= process.cpu_burst_ms:
            return start_ms, end_ms
        print_error(
            "El intervalo debe tener inicio menor que fin y terminar, como "
            f"maximo, en {process.cpu_burst_ms} ms."
        )