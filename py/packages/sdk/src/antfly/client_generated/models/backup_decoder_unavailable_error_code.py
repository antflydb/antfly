from enum import StrEnum


class BackupDecoderUnavailableErrorCode(StrEnum):
    BACKUP_DECODER_UNAVAILABLE = "backup_decoder_unavailable"

    def __str__(self) -> str:
        return str(self.value)
