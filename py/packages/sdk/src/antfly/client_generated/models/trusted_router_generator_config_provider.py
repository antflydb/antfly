from enum import StrEnum


class TrustedRouterGeneratorConfigProvider(StrEnum):
    TRUSTEDROUTER = "trustedrouter"

    def __str__(self) -> str:
        return str(self.value)
