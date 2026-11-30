# dataclass genera el inicializador de cada bloque a partir de sus campos.
from dataclasses import dataclass
# textwrap ajusta los datos de cada bloque al ancho de su segmento en la barra.
import textwrap

from core.event_log import EventLogger
from core.process import ProcessControlBlock, ProcessState


# Capacidad total configurada para el sistema simulado.
CPU_CORES = 1
RAM_BYTES = 4294967296


class MemoryAccessViolation(ValueError):
    """Se intenta acceder a una direccion fuera de la memoria permitida."""


@dataclass
class MemoryBlock:
    start_address: int
    size_bytes: int
    process_pid: int | None = None
    process_name: str | None = None
    process_priority: int | None = None
    shared_region_id: int | None = None
    shared_region_name: str | None = None

    @property
    def is_free(self) -> bool:
        return self.process_pid is None and self.shared_region_id is None


class ResourcePool:
    def __init__(self, event_logger: EventLogger | None = None) -> None:
        # Los bloques se guardan en orden de direccion; al inicio toda la RAM
        # forma un solo bloque libre.
        self.cpu_cores_total = CPU_CORES
        self.memory_bytes_total = RAM_BYTES
        self.cpu_cores_free = CPU_CORES
        self.memory_bytes_free = RAM_BYTES
        self.memory_allocations: dict[int, int] = {}
        self.shared_memory_allocations: dict[int, int] = {}
        self.shared_region_owners: dict[int, int | None] = {}
        self.shared_region_owner_processes: dict[
            int, ProcessControlBlock | None
        ] = {}
        self.event_logger = event_logger
        self.memory_blocks = [MemoryBlock(start_address=0, size_bytes=RAM_BYTES)]

    def request_memory(self, process: ProcessControlBlock) -> str:
        self._record_event(
            "MEMORY_ALLOCATION_REQUESTED",
            process,
            {"size_bytes": process.memory_bytes, "strategy": "First Fit"},
        )
        try:
            diagram = self._allocate_memory(process)
        except (ValueError, RuntimeError) as error:
            self._record_event(
                "MEMORY_ALLOCATION_FAILED",
                process,
                {"size_bytes": process.memory_bytes, "reason": str(error)},
            )
            raise

        start, limit = self.get_process_memory_bounds(process)
        self._record_event(
            "MEMORY_ALLOCATED",
            process,
            {
                "size_bytes": process.memory_bytes,
                "start_address": start,
                "end_address_inclusive": limit - 1,
                "strategy": "First Fit",
            },
        )
        return diagram

    def has_contiguous_free_block(self, size_bytes: int) -> bool:
        """Indica si First Fit encontraria un bloque libre del tamano solicitado."""
        if size_bytes <= 0 or size_bytes > self.memory_bytes_free:
            return False
        return any(
            block.is_free and block.size_bytes >= size_bytes
            for block in self.memory_blocks
        )

    def _allocate_memory(self, process: ProcessControlBlock) -> str:
        if process.state is ProcessState.TERMINATED:
            raise ValueError("No se puede asignar memoria a un proceso terminado.")
        if process.memory_bytes <= 0:
            raise ValueError("La memoria solicitada debe ser mayor que cero.")
        if process.pid in self.memory_allocations:
            raise ValueError("El proceso ya tiene memoria asignada.")
        if process.memory_bytes > self.memory_bytes_free:
            raise ValueError("No hay suficiente memoria RAM disponible.")

        block_index = next(
            (
                index
                for index, block in enumerate(self.memory_blocks)
                if block.is_free and block.size_bytes >= process.memory_bytes
            ),
            None,
        )
        if block_index is None:
            raise ValueError(
                "No hay un bloque contiguo libre suficientemente grande "
                "para este proceso."
            )

        free_block = self.memory_blocks[block_index]
        allocated_block = MemoryBlock(
            start_address=free_block.start_address,
            size_bytes=process.memory_bytes,
            process_pid=process.pid,
            process_name=process.name,
            process_priority=process.priority,
        )
        remaining_bytes = free_block.size_bytes - process.memory_bytes
        replacement_blocks = [allocated_block]
        if remaining_bytes:
            replacement_blocks.append(
                MemoryBlock(
                    start_address=free_block.start_address + process.memory_bytes,
                    size_bytes=remaining_bytes,
                )
            )
        self.memory_blocks[block_index : block_index + 1] = replacement_blocks

        self.memory_bytes_free -= process.memory_bytes
        self.memory_allocations[process.pid] = process.memory_bytes
        process.assigned_resources.append("RAM")
        return self.draw_memory()

    def reserve_shared_memory(
        self,
        region_id: int,
        region_name: str,
        size_bytes: int,
    ) -> int:
        """Reserva una unica region fisica compartida y devuelve su direccion."""
        self._record_event(
            "SHARED_MEMORY_ALLOCATION_REQUESTED",
            details={
                "region_id": region_id,
                "region_name": region_name,
                "size_bytes": size_bytes,
            },
        )
        try:
            address = self._reserve_shared_memory(
                region_id,
                region_name,
                size_bytes,
            )
        except (ValueError, RuntimeError) as error:
            self._record_event(
                "SHARED_MEMORY_ALLOCATION_FAILED",
                details={
                    "region_id": region_id,
                    "region_name": region_name,
                    "size_bytes": size_bytes,
                    "reason": str(error),
                },
            )
            raise
        self._record_event(
            "SHARED_MEMORY_ALLOCATED",
            details={
                "region_id": region_id,
                "region_name": region_name,
                "size_bytes": size_bytes,
                "start_address": address,
                "end_address_inclusive": address + size_bytes - 1,
            },
        )
        return address

    def _reserve_shared_memory(
        self,
        region_id: int,
        region_name: str,
        size_bytes: int,
    ) -> int:
        if region_id <= 0 or region_id in self.shared_memory_allocations:
            raise ValueError("El ID de region debe ser positivo y unico.")
        if not region_name.strip():
            raise ValueError("El nombre de la region no puede estar vacio.")
        if size_bytes <= 0:
            raise ValueError("La region debe ocupar mas de cero bytes.")
        if size_bytes > self.memory_bytes_free:
            raise ValueError("No hay suficiente RAM para la region compartida.")

        block_index = next(
            (
                index
                for index, block in enumerate(self.memory_blocks)
                if block.is_free and block.size_bytes >= size_bytes
            ),
            None,
        )
        if block_index is None:
            raise ValueError(
                "No hay un bloque contiguo libre suficientemente grande "
                "para la region compartida."
            )

        free_block = self.memory_blocks[block_index]
        region_block = MemoryBlock(
            start_address=free_block.start_address,
            size_bytes=size_bytes,
            shared_region_id=region_id,
            shared_region_name=region_name.strip(),
        )
        remaining_bytes = free_block.size_bytes - size_bytes
        replacement_blocks = [region_block]
        if remaining_bytes:
            replacement_blocks.append(
                MemoryBlock(
                    start_address=free_block.start_address + size_bytes,
                    size_bytes=remaining_bytes,
                )
            )
        self.memory_blocks[block_index : block_index + 1] = replacement_blocks
        self.memory_bytes_free -= size_bytes
        self.shared_memory_allocations[region_id] = size_bytes
        self.shared_region_owners[region_id] = None
        self.shared_region_owner_processes[region_id] = None
        return region_block.start_address

    def release_shared_memory(self, region_id: int) -> None:
        """Libera el bloque de una region cuando ya no tiene procesos asociados."""
        if region_id not in self.shared_memory_allocations:
            raise ValueError("La region compartida no tiene RAM reservada.")

        for block in self.memory_blocks:
            if block.shared_region_id == region_id:
                self.memory_bytes_free += block.size_bytes
                del self.shared_memory_allocations[region_id]
                self.shared_region_owners.pop(region_id, None)
                self.shared_region_owner_processes.pop(region_id, None)
                block.shared_region_id = None
                block.shared_region_name = None
                self._merge_adjacent_free_blocks()
                self._record_event(
                    "SHARED_MEMORY_RELEASED",
                    details={
                        "region_id": region_id,
                        "size_bytes": block.size_bytes,
                        "start_address": block.start_address,
                    },
                )
                return

        raise RuntimeError("No se encontro el bloque de RAM de la region.")

    def release_memory(self, process: ProcessControlBlock) -> str:
        try:
            start, limit = self.get_process_memory_bounds(process)
            diagram = self._release_memory(process)
        except (ValueError, RuntimeError) as error:
            self._record_event(
                "MEMORY_RELEASE_FAILED",
                process,
                {"reason": str(error)},
            )
            raise
        self._record_event(
            "MEMORY_RELEASED",
            process,
            {
                "size_bytes": limit - start,
                "start_address": start,
                "end_address_inclusive": limit - 1,
            },
        )
        return diagram

    def _release_memory(self, process: ProcessControlBlock) -> str:
        if process.pid not in self.memory_allocations:
            raise ValueError("El proceso no tiene memoria asignada.")

        for block_index, block in enumerate(self.memory_blocks):
            if block.process_pid == process.pid:
                block.process_pid = None
                block.process_name = None
                block.process_priority = None
                self.memory_bytes_free += block.size_bytes
                del self.memory_allocations[process.pid]
                if "RAM" in process.assigned_resources:
                    process.assigned_resources.remove("RAM")
                self._merge_adjacent_free_blocks()
                return self.draw_memory()

        raise RuntimeError("No se encontró el bloque de memoria registrado.")

    def _record_event(
        self,
        event: str,
        process: ProcessControlBlock | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        if self.event_logger is not None:
            self.event_logger.record(event, process=process, details=details)

    def get_process_memory_bounds(
        self,
        process: ProcessControlBlock,
    ) -> tuple[int, int]:
        """Devuelve el inicio y el limite exclusivo del bloque privado."""
        for block in self.memory_blocks:
            if block.process_pid == process.pid:
                return block.start_address, block.start_address + block.size_bytes
        raise ValueError("El proceso no tiene un bloque de memoria privado asignado.")

    def get_process_memory_access_address(
        self,
        process: ProcessControlBlock,
    ) -> int:
        """Calcula la direccion fisica a partir de la posicion relativa."""
        start, _ = self.get_process_memory_bounds(process)
        if process.memory_access_offset_bytes is None:
            raise RuntimeError("Falta configurar la posicion del acceso a memoria.")
        return start + process.memory_access_offset_bytes

    def validate_memory_access(
        self,
        process: ProcessControlBlock,
        address: int,
        size_bytes: int,
        *,
        private_only: bool = False,
    ) -> str:
        """Valida todos los bytes de un acceso privado o compartido."""
        if address < 0 or size_bytes <= 0:
            self._record_event(
                "MEMORY_ACCESS_FAILED",
                process,
                {
                    "address": address,
                    "size_bytes": size_bytes,
                    "reason": "invalid address or access size",
                },
            )
            raise MemoryAccessViolation(
                f"El rango iniciado en {address} B con tamano "
                f"{size_bytes} B no es valido."
            )

        access_limit = address + size_bytes
        private_bounds = self.get_process_memory_bounds(process)
        private_start, private_limit = private_bounds
        if private_start <= address and access_limit <= private_limit:
            self._record_event(
                "MEMORY_ACCESS_SEARCH",
                process,
                {
                    "address": address,
                    "size_bytes": size_bytes,
                    "relative_offset_bytes": address - private_start,
                    "area": "private",
                    "result": "allowed",
                },
            )
            return "memoria privada"

        if not private_only and process.shared_region_id is not None:
            for block in self.memory_blocks:
                if (
                    block.shared_region_id == process.shared_region_id
                    and block.start_address
                    <= address
                    and access_limit
                    <= block.start_address + block.size_bytes
                ):
                    if (
                        self.shared_region_owners.get(block.shared_region_id)
                        != process.pid
                        or not process.shared_region_active
                    ):
                        self._record_event(
                            "MEMORY_ACCESS_FAILED",
                            process,
                            {
                                "address": address,
                                "size_bytes": size_bytes,
                                "region_id": block.shared_region_id,
                                "reason": "shared region lock not owned",
                            },
                        )
                        raise PermissionError(
                            "El proceso no posee el bloqueo de la region "
                            f"compartida {block.shared_region_id}."
                        )
                    self._record_event(
                        "MEMORY_ACCESS_SEARCH",
                        process,
                        {
                            "address": address,
                            "size_bytes": size_bytes,
                            "area": "shared",
                            "region_id": block.shared_region_id,
                            "result": "allowed",
                        },
                    )
                    return f"region compartida {block.shared_region_id}"

        private_end = private_limit - 1
        self._record_event(
            "MEMORY_ACCESS_FAILED",
            process,
            {
                "address": address,
                "size_bytes": size_bytes,
                "relative_offset_bytes": address - private_start,
                "private_range": [private_start, private_limit],
                "reason": "access outside allowed memory",
            },
        )
        raise MemoryAccessViolation(
            f"El acceso {address}-{access_limit - 1} B excede los limites "
            f"de memoria permitidos. "
            f"El bloque privado del PID {process.pid} permite "
            f"{private_start}-{private_end} B."
        )

    def _merge_adjacent_free_blocks(self) -> None:
        merged_blocks: list[MemoryBlock] = []
        for block in self.memory_blocks:
            if (
                merged_blocks
                and merged_blocks[-1].is_free
                and block.is_free
            ):
                merged_blocks[-1].size_bytes += block.size_bytes
            else:
                merged_blocks.append(block)
        self.memory_blocks = merged_blocks

    def draw_memory(
        self,
        remaining_cpu_ms: dict[int, int] | None = None,
        cpu_pid: int | None = None,
        cpu_used_ms: int | None = None,
        suspended_pids: set[int] | None = None,
        shared_process_status: dict[int, str] | None = None,
    ) -> str:
        bar_width = 64
        bytes_per_mb = 1024 * 1024
        used_bytes = self.memory_bytes_total - self.memory_bytes_free
        used_mb = used_bytes / bytes_per_mb
        total_mb = self.memory_bytes_total / bytes_per_mb
        free_mb = self.memory_bytes_free / bytes_per_mb
        used_percent = used_bytes / self.memory_bytes_total * 100

        def format_mb(value: float) -> str:
            return str(int(value)) if value.is_integer() else f"{value:.2f}"

        bar_segments = []
        for block in self.memory_blocks:
            size_mb = block.size_bytes / bytes_per_mb
            size_label = format_mb(size_mb)
            label = f" {size_label} "
            segment_min_width = len(label) + 2
            if block.shared_region_id is not None:
                owner_pid = self.shared_region_owners.get(block.shared_region_id)
                owner_process = self.shared_region_owner_processes.get(
                    block.shared_region_id
                )
                owner_label = (
                    f"PID {owner_process.pid}: {owner_process.name}"
                    if owner_process is not None
                    else f"PID {owner_pid}"
                    if owner_pid is not None
                    else "SIN USO"
                )
                segment_min_width = max(
                    segment_min_width,
                    len(f"REGION {block.shared_region_id}: {block.shared_region_name}"),
                    len(owner_label),
                    len(self._shared_usage_label(owner_process)),
                    len("COMPARTIDA"),
                )
            elif block.process_pid is not None and shared_process_status:
                segment_min_width = max(
                    segment_min_width,
                    len(shared_process_status.get(block.process_pid, "")),
                )
            segment_width = max(
                segment_min_width,
                round(block.size_bytes * bar_width / self.memory_bytes_total),
            )
            if (
                cpu_pid is not None
                and block.process_pid == cpu_pid
                and remaining_cpu_ms is not None
            ):
                segment_width = max(
                    segment_width,
                    len(f"Usado: {cpu_used_ms} ms"),
                    len(f"Restante: {remaining_cpu_ms[block.process_pid]} ms"),
                )
            if block.is_free:
                symbol = "░"
            elif block.shared_region_id is not None:
                symbol = "▓"
            else:
                symbol = "█"
            side_width = (segment_width - len(label)) // 2
            remainder_width = segment_width - len(label) - side_width
            bar_segments.append(
                symbol * side_width
                + label
                + symbol * remainder_width
            )

        # La fila de prioridades se alinea con los mismos segmentos y queda
        # arriba de la barra para no recargar los datos inferiores.
        priority_segments = [
            (
                str(block.process_priority)
                if block.process_pid is not None
                else ""
            ).center(len(bar_segments[index]))
            for index, block in enumerate(self.memory_blocks)
        ]
        priority_line = (
            " " * len("RAM: [") + "|".join(priority_segments) + "]"
        )
        # La primera fila de estado identifica al proceso que posee la region;
        # la segunda distingue la region compartida de RAM privada y libre.
        def owner_label(block: MemoryBlock) -> str:
            if block.shared_region_id is not None:
                owner_process = self.shared_region_owner_processes.get(
                    block.shared_region_id
                )
                if owner_process is not None:
                    return f"PID {owner_process.pid}: {owner_process.name}"
                return "SIN USO"
            if (
                block.process_pid is not None
                and suspended_pids is not None
                and block.process_pid in suspended_pids
            ):
                return "SUSPENDIDO"
            return ""

        owner_segments = [
            owner_label(block).center(len(bar_segments[index]))
            for index, block in enumerate(self.memory_blocks)
        ]
        owner_usage_segments = [
            (
                self._shared_usage_label(
                    self.shared_region_owner_processes.get(block.shared_region_id)
                )
                if block.shared_region_id is not None
                else ""
            ).center(len(bar_segments[index]))
            for index, block in enumerate(self.memory_blocks)
        ]
        region_type_segments = [
            (
                "COMPARTIDA"
                if block.shared_region_id is not None
                else ""
            ).center(len(bar_segments[index]))
            for index, block in enumerate(self.memory_blocks)
        ]
        bar_line = "RAM: [" + "|".join(bar_segments) + "]"
        lines = [
            "Leyenda: █ RAM privada | ▓ RAM compartida | ░ RAM libre",
            "Prioridad por bloque (mismo orden que la RAM):",
            priority_line,
            " " * len("RAM: [") + "|".join(owner_segments) + "]",
            " " * len("RAM: [") + "|".join(owner_usage_segments) + "]",
            " " * len("RAM: [") + "|".join(region_type_segments) + "]",
            bar_line,
        ]
        block_details = []
        for block in self.memory_blocks:
            if block.is_free:
                details = ["LIBRE", f"@ {block.start_address} B"]
            elif block.shared_region_id is not None:
                details = [
                    f"COMPARTIDA {block.shared_region_id}: "
                    f"{block.shared_region_name}",
                    f"@ {block.start_address} B",
                ]
            else:
                details = [
                    f"PID {block.process_pid}: {block.process_name}",
                    f"@ {block.start_address} B",
                ]
                if shared_process_status:
                    process_status = shared_process_status.get(block.process_pid)
                    if process_status:
                        details.append(process_status)
                if cpu_pid is not None and block.process_pid == cpu_pid:
                    details.extend(
                        [
                            f"Usado: {cpu_used_ms} ms",
                            f"Restante: {remaining_cpu_ms[block.process_pid]} ms",
                        ]
                    )
                elif remaining_cpu_ms is not None:
                    details.append(
                        f"CPU: {remaining_cpu_ms.get(block.process_pid, 0)} ms"
                    )

            segment_width = len(bar_segments[len(block_details)])
            wrapped_details = [
                wrapped_line
                for detail in details
                for wrapped_line in (
                    textwrap.wrap(
                        detail,
                        width=segment_width,
                        break_long_words=True,
                        break_on_hyphens=False,
                    )
                    or [""]
                )
            ]
            block_details.append(wrapped_details)

        detail_rows = max(map(len, block_details), default=0)
        bar_prefix_width = len("RAM: [")
        for row_index in range(detail_rows):
            row_segments = [
                details[row_index].ljust(len(bar_segments[index]))
                if row_index < len(details)
                else " " * len(bar_segments[index])
                for index, details in enumerate(block_details)
            ]
            lines.append(" " * bar_prefix_width + "|".join(row_segments) + "]")

        lines[6] += (
            " "
            + f"{format_mb(used_mb)} / {format_mb(total_mb)} MB "
            + f"({used_percent:.1f}% en uso | {format_mb(free_mb)} MB libres)"
        )

        return "\n" + "\n".join(lines)

    @staticmethod
    def _shared_usage_label(
        process: ProcessControlBlock | None,
    ) -> str:
        if (
            process is None
            or process.shared_use_start_ms is None
            or process.shared_use_end_ms is None
        ):
            return ""

        planned_ms = process.shared_use_end_ms - process.shared_use_start_ms
        elapsed_cpu_ms = process.cpu_burst_ms - process.remaining_cpu_ms
        used_ms = min(
            max(elapsed_cpu_ms - process.shared_use_start_ms, 0),
            planned_ms,
        )
        return (
            f"USO: {used_ms}/{planned_ms} ms "
            f"(restan {planned_ms - used_ms} ms)"
        )

    def list_memory_blocks(self) -> str:
        self._record_event(
            "MEMORY_MAP_SEARCH",
            details={"block_count": len(self.memory_blocks)},
        )
        bytes_per_mb = 1024 * 1024
        lines = ["Bloques de memoria (ordenados por direccion):"]

        for index, block in enumerate(self.memory_blocks, start=1):
            end_address = block.start_address + block.size_bytes - 1
            size_mb = block.size_bytes / bytes_per_mb
            status = "LIBRE" if block.is_free else "OCUPADO"
            if block.is_free:
                process = "Sin proceso"
            elif block.shared_region_id is not None:
                process = (
                    f"Region compartida {block.shared_region_id}: "
                    f"{block.shared_region_name}"
                )
            else:
                process = f"PID {block.process_pid}: {block.process_name}"
            lines.append(
                f"{index}. {status} | {process} | "
                f"Direccion: {block.start_address}-{end_address} bytes | "
                f"Tamano: {block.size_bytes} bytes ({size_mb:g} MB)"
            )

        return "\n".join(lines)