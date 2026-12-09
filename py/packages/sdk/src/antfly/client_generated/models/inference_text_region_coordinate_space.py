from enum import StrEnum


class InferenceTextRegionCoordinateSpace(StrEnum):
    IMAGE_PIXELS_TOP_LEFT = "image_pixels_top_left"
    UNKNOWN = "unknown"

    def __str__(self) -> str:
        return str(self.value)
