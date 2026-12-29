from enum import StrEnum


class TrustedRouterEmbedderConfigProvider(StrEnum):
    TRUSTEDROUTER = "trustedrouter"

    def __str__(self) -> str:
        return str(self.value)
