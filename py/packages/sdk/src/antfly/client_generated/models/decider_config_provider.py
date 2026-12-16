from enum import StrEnum


class DeciderConfigProvider(StrEnum):
    ANTFLY = "antfly"
    CLOUDFLARE = "cloudflare"
    GEMINI = "gemini"
    JEV = "jev"
    OPENAI = "openai"
    VERTEX = "vertex"

    def __str__(self) -> str:
        return str(self.value)
