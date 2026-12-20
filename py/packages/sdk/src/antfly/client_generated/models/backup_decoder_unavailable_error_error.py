from enum import StrEnum


class BackupDecoderUnavailableErrorError(StrEnum):
    BACKUP_DECODER_UNAVAILABLE = "backup decoder unavailable"

    def __str__(self) -> str:
        return str(self.value)
