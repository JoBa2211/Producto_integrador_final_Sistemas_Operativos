from collections import deque
from dataclasses import dataclass, field

from core.process import ProcessControlBlock
from core.resource import ResourcePool
from ipc.semaphore import BinarySemaphore


@dataclass
class SharedMemoryRegion:
    """Region fisica reservada una sola vez y asociada a varios procesos."""

    region_id: int
    name: str
    size_bytes: int
    start_address: int
    participants: set[int] = field(default_factory=set)
    owner_pid: int | None = None
    waiting_pids: deque[int] = field(default_factory=deque)
    semaphore: BinarySemaphore = field(default_factory=BinarySemaphore)


class SharedMemoryManager:
    """Administra regiones compartidas, permisos y exclusion mutua."""

    def __init__(self, resources: ResourcePool) -> None:
        self.resources = resources
        self.regions: dict[int, SharedMemoryRegion] = {}
        self.processes: dict[int, ProcessControlBlock] = {}
        self._next_region_id = 1

    def list_regions(self) -> list[SharedMemoryRegion]:
        """Devuelve las regiones disponibles en orden de ID."""
        return [self.regions[key] for key in sorted(self.regions)]

    def create_region(
        self,
        name: str,
        size_bytes: int,
        creator: ProcessControlBlock,
        start_ms: int,
        end_ms: int,
    ) -> SharedMemoryRegion:
        """Reserva RAM para una region y asocia al proceso que la crea."""
        try:
            self._validate_interval(creator, start_ms, end_ms)
        except ValueError as error:
            self._record_event(
                "SHARED_MEMORY_CREATION_FAILED",
                creator,
                {"name": name, "reason": str(error)},
            )
            raise
        region_id = self._next_region_id
        address = self.resources.reserve_shared_memory(
            region_id,
            name,
            size_bytes,
        )
        region = SharedMemoryRegion(
            region_id=region_id,
            name=name.strip(),
            size_bytes=size_bytes,
            start_address=address,
            participants={creator.pid},
        )
        self.regions[region_id] = region
        self._next_region_id += 1
        creator.configure_shared_memory_use(region_id, start_ms, end_ms)
        creator.assigned_resources.append(f"Memoria compartida {region_id}")
        self.processes[creator.pid] = creator
        self._record_event(
            "SHARED_MEMORY_PROCESS_ASSOCIATED",
            creator,
            {
                "region_id": region_id,
                "region_name": region.name,
                "start_ms": start_ms,
                "end_ms": end_ms,
            },
        )
        return region

    def associate_process(
        self,
        process: ProcessControlBlock,
        region_id: int,
        start_ms: int,
        end_ms: int,
    ) -> SharedMemoryRegion:
        """Asocia un proceso a una region existente sin reservar RAM adicional."""
        try:
            self._validate_interval(process, start_ms, end_ms)
        except ValueError as error:
            self._record_event(
                "SHARED_MEMORY_ASSOCIATION_FAILED",
                process,
                {
                    "region_id": region_id,
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                    "reason": str(error),
                },
            )
            raise
        region = self.regions.get(region_id)
        if region is None:
            error = f"No existe la region compartida {region_id}."
            self._record_event(
                "SHARED_MEMORY_ASSOCIATION_FAILED",
                process,
                {"region_id": region_id, "reason": error},
            )
            raise ValueError(error)
        if process.pid in region.participants:
            error = "El proceso ya esta asociado a esa region."
            self._record_event(
                "SHARED_MEMORY_ASSOCIATION_FAILED",
                process,
                {"region_id": region_id, "reason": error},
            )
            raise ValueError(error)

        process.configure_shared_memory_use(region_id, start_ms, end_ms)
        region.participants.add(process.pid)
        process.assigned_resources.append(f"Memoria compartida {region_id}")
        self.processes[process.pid] = process
        self._record_event(
            "SHARED_MEMORY_PROCESS_ASSOCIATED",
            process,
            {
                "region_id": region_id,
                "region_name": region.name,
                "start_ms": start_ms,
                "end_ms": end_ms,
            },
        )
        return region

    @staticmethod
    def _validate_interval(
        process: ProcessControlBlock,
        start_ms: int,
        end_ms: int,
    ) -> None:
        if process.shared_region_id is not None:
            raise ValueError("El proceso ya tiene una region compartida asociada.")
        if start_ms < 0 or end_ms <= start_ms:
            raise ValueError("El inicio debe ser >= 0 y el fin debe ser posterior.")
        if end_ms > process.cpu_burst_ms:
            raise ValueError(
                "El intervalo no puede terminar despues de la duracion del proceso."
            )

    def try_acquire(self, process: ProcessControlBlock) -> bool:
        """Intenta tomar la region; registra al proceso si ya esta ocupada."""
        region = self._get_process_region(process)
        if region.owner_pid == process.pid:
            return True
        if region.owner_pid is None and region.semaphore.try_acquire():
            self._set_owner(region, process.pid)
            self._record_event(
                "SHARED_MEMORY_ACCESS_GRANTED",
                process,
                {"region_id": region.region_id},
            )
            return True
        already_waiting = process.pid in region.waiting_pids
        if not already_waiting:
            region.waiting_pids.append(process.pid)
        owner = self.processes.get(region.owner_pid)
        self._record_event(
            "SHARED_MEMORY_ACCESS_WAITING",
            process,
            {
                "region_id": region.region_id,
                "region_name": region.name,
                "reason": "semaphore occupied",
                "owner_pid": region.owner_pid,
                "owner_name": owner.name if owner is not None else None,
                "already_waiting": already_waiting,
            },
        )
        return False

    def release_access(self, process: ProcessControlBlock) -> int | None:
        """Libera el acceso o entrega el semaforo al siguiente proceso en espera."""
        region = self._get_process_region(process)
        if region.owner_pid != process.pid:
            raise ValueError("El proceso no posee el bloqueo de esta region.")

        process.shared_region_active = False
        self._record_event(
            "SHARED_MEMORY_ACCESS_RELEASED",
            process,
            {"region_id": region.region_id},
        )
        if region.waiting_pids:
            next_pid = region.waiting_pids.popleft()
            self._set_owner(region, next_pid)
            next_process = self.processes[next_pid]
            self._record_event(
                "SHARED_MEMORY_ACCESS_GRANTED",
                next_process,
                {"region_id": region.region_id, "transferred_from": process.pid},
            )
            return next_pid

        self._set_owner(region, None)
        region.semaphore.release()
        return None

    def cancel_wait(self, process: ProcessControlBlock) -> None:
        """Quita un proceso de la fila de espera sin liberar su asociacion."""
        if process.shared_region_id is None:
            return
        region = self.regions.get(process.shared_region_id)
        if region is not None:
            region.waiting_pids = deque(
                pid for pid in region.waiting_pids if pid != process.pid
            )

    def detach_process(self, process: ProcessControlBlock) -> int | None:
        """Retira un proceso y libera su region si ya no quedan participantes."""
        region_id = process.shared_region_id
        if region_id is None:
            return None
        region = self.regions.get(region_id)
        if region is None:
            raise RuntimeError("El PCB referencia una region inexistente.")

        self.cancel_wait(process)
        next_pid = None
        if region.owner_pid == process.pid:
            process.shared_region_active = False
            self._record_event(
                "SHARED_MEMORY_ACCESS_RELEASED",
                process,
                {"region_id": region_id, "reason": "process detached"},
            )
            if region.waiting_pids:
                next_pid = region.waiting_pids.popleft()
                self._set_owner(region, next_pid)
                self._record_event(
                    "SHARED_MEMORY_ACCESS_GRANTED",
                    self.processes[next_pid],
                    {"region_id": region_id, "transferred_from": process.pid},
                )
            else:
                self._set_owner(region, None)
                region.semaphore.release()

        region.participants.remove(process.pid)
        resource_name = f"Memoria compartida {region_id}"
        if resource_name in process.assigned_resources:
            process.assigned_resources.remove(resource_name)
        process.shared_region_id = None
        process.shared_use_start_ms = None
        process.shared_use_end_ms = None
        self.processes.pop(process.pid, None)
        self._record_event(
            "SHARED_MEMORY_PROCESS_DETACHED",
            process,
            {"region_id": region_id},
        )

        if not region.participants:
            if region.owner_pid is not None or region.waiting_pids:
                raise RuntimeError("No se puede liberar una region todavia ocupada.")
            del self.regions[region_id]
            del self.resources.shared_region_owners[region_id]
            self.resources.release_shared_memory(region_id)
        return next_pid

    def _get_process_region(
        self,
        process: ProcessControlBlock,
    ) -> SharedMemoryRegion:
        if process.shared_region_id is None:
            raise ValueError("El proceso no tiene region compartida asociada.")
        region = self.regions.get(process.shared_region_id)
        if region is None or process.pid not in region.participants:
            raise ValueError("El proceso no esta asociado a una region disponible.")
        return region

    def _set_owner(
        self,
        region: SharedMemoryRegion,
        process_pid: int | None,
    ) -> None:
        """Actualiza el propietario y los datos que muestra el diagrama."""
        process = (
            self.processes.get(process_pid)
            if process_pid is not None
            else None
        )
        if process_pid is not None and process is None:
            raise RuntimeError("No se encontro el proceso propietario de la region.")
        region.owner_pid = process_pid
        self.resources.shared_region_owners[region.region_id] = process_pid
        self.resources.shared_region_owner_processes[region.region_id] = process

    def _record_event(
        self,
        event: str,
        process: ProcessControlBlock | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        logger = self.resources.event_logger
        if logger is not None:
            logger.record(event, process=process, details=details)
