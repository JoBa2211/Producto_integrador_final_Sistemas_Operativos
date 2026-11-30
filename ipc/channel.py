from collections import defaultdict, deque
from dataclasses import dataclass

from core.event_log import EventLogger
from core.process import ProcessControlBlock, ProcessState


@dataclass(frozen=True)
class Message:
    sender_pid: int
    sender_name: str
    recipient_pid: int
    recipient_name: str
    content: str
    sent_at_ms: int
    sender_cpu_ms: int


class MessageChannel:
    """Buzones FIFO del simulador, independientes de la RAM simulada."""

    def __init__(self, event_logger: EventLogger | None = None) -> None:
        self._mailboxes: dict[int, deque[Message]] = defaultdict(deque)
        self.event_logger = event_logger

    def send(
        self,
        sender: ProcessControlBlock,
        recipient: ProcessControlBlock | None,
        content: str,
        simulation_time_ms: int,
        sender_cpu_ms: int,
    ) -> tuple[Message | None, str | None]:
        if recipient is None:
            reason = "El destinatario ya no existe en el simulador."
            self._record(
                "MESSAGE_REJECTED",
                sender,
                simulation_time_ms,
                {
                    "recipient_pid": sender.message_recipient_pid,
                    "reason": reason,
                },
            )
            return None, reason
        if recipient.state is ProcessState.TERMINATED:
            reason = "El destinatario ya termino y no puede recibir mensajes."
            self._record(
                "MESSAGE_REJECTED",
                sender,
                simulation_time_ms,
                {
                    "recipient_pid": recipient.pid,
                    "recipient_name": recipient.name,
                    "reason": reason,
                },
            )
            return None, reason

        message = Message(
            sender_pid=sender.pid,
            sender_name=sender.name,
            recipient_pid=recipient.pid,
            recipient_name=recipient.name,
            content=content,
            sent_at_ms=simulation_time_ms,
            sender_cpu_ms=sender_cpu_ms,
        )
        self._mailboxes[recipient.pid].append(message)
        self._record(
            "MESSAGE_SENT",
            sender,
            simulation_time_ms,
            {
                "recipient_pid": recipient.pid,
                "recipient_name": recipient.name,
                "content": content,
                "sender_cpu_ms": sender_cpu_ms,
                "mailbox_size": len(self._mailboxes[recipient.pid]),
            },
        )
        return message, None

    def receive_all(
        self,
        recipient: ProcessControlBlock,
        simulation_time_ms: int,
    ) -> tuple[Message, ...]:
        mailbox = self._mailboxes.pop(recipient.pid, deque())
        messages = tuple(mailbox)
        for message in messages:
            self._record(
                "MESSAGE_RECEIVED",
                recipient,
                simulation_time_ms,
                {
                    "sender_pid": message.sender_pid,
                    "sender_name": message.sender_name,
                    "content": message.content,
                    "sent_at_ms": message.sent_at_ms,
                    "sender_cpu_ms": message.sender_cpu_ms,
                },
            )
        return messages

    def _record(
        self,
        event: str,
        process: ProcessControlBlock,
        simulation_time_ms: int,
        details: dict[str, int | str],
    ) -> None:
        if self.event_logger is not None:
            self.event_logger.record(
                event,
                simulation_time_ms=simulation_time_ms,
                process=process,
                details=details,
            )
