from enum import StrEnum


class EmbedderProvider(StrEnum):
    ANTFLY = "antfly"
    BEDROCK = "bedrock"
    CLOUDFLARE = "cloudflare"
    COHERE = "cohere"
    GEMINI = "gemini"
    OLLAMA = "ollama"
    OPENAI = "openai"
    OPENROUTER = "openrouter"
    TRUSTEDROUTER = "trustedrouter"
    VERTEX = "vertex"

    def __str__(self) -> str:
        return str(self.value)
