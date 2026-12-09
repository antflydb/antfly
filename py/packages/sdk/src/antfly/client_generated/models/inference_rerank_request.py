from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.image_url_content_part import ImageURLContentPart
    from ..models.media_content_part import MediaContentPart
    from ..models.source_content_part import SourceContentPart
    from ..models.text_content_part import TextContentPart


T = TypeVar("T", bound="InferenceRerankRequest")


@_attrs_define
class InferenceRerankRequest:
    """
    Attributes:
        model (str): Name of reranking model from models_dir/rerankers/ Example: BAAI/bge-reranker-v2-m3.
        query (str): Search query for relevance scoring Example: machine learning applications.
        documents (list[list[ImageURLContentPart | MediaContentPart | SourceContentPart | TextContentPart] | str]):
            Documents to rerank. Each entry is a string or an array of text and image
            content parts. An empty array is invalid.
             Example: ['Introduction to machine learning...', [{'type': 'text', 'text': 'Quarterly invoice'}, {'type':
            'image_url', 'image_url': {'url': 'data:image/png;base64,iVBORw0KGgo...'}}]].
    """

    model: str
    query: str
    documents: list[list[ImageURLContentPart | MediaContentPart | SourceContentPart | TextContentPart] | str]

    def to_dict(self) -> dict[str, Any]:
        from ..models.image_url_content_part import ImageURLContentPart
        from ..models.media_content_part import MediaContentPart
        from ..models.text_content_part import TextContentPart

        model = self.model

        query = self.query

        documents = []
        for documents_item_data in self.documents:
            documents_item: list[dict[str, Any]] | str
            if isinstance(documents_item_data, list):
                documents_item = []
                for componentsschemas_chat_message_content_type_1_item_data in documents_item_data:
                    componentsschemas_chat_message_content_type_1_item: dict[str, Any]
                    if isinstance(componentsschemas_chat_message_content_type_1_item_data, TextContentPart):
                        componentsschemas_chat_message_content_type_1_item = (
                            componentsschemas_chat_message_content_type_1_item_data.to_dict()
                        )
                    elif isinstance(componentsschemas_chat_message_content_type_1_item_data, ImageURLContentPart):
                        componentsschemas_chat_message_content_type_1_item = (
                            componentsschemas_chat_message_content_type_1_item_data.to_dict()
                        )
                    elif isinstance(componentsschemas_chat_message_content_type_1_item_data, MediaContentPart):
                        componentsschemas_chat_message_content_type_1_item = (
                            componentsschemas_chat_message_content_type_1_item_data.to_dict()
                        )
                    else:
                        componentsschemas_chat_message_content_type_1_item = (
                            componentsschemas_chat_message_content_type_1_item_data.to_dict()
                        )

                    documents_item.append(componentsschemas_chat_message_content_type_1_item)

            else:
                documents_item = documents_item_data
            documents.append(documents_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "model": model,
                "query": query,
                "documents": documents,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.image_url_content_part import ImageURLContentPart
        from ..models.media_content_part import MediaContentPart
        from ..models.source_content_part import SourceContentPart
        from ..models.text_content_part import TextContentPart

        d = dict(src_dict)
        model = d.pop("model")

        query = d.pop("query")

        documents = []
        _documents = d.pop("documents")
        for documents_item_data in _documents:

            def _parse_documents_item(
                data: object,
            ) -> list[ImageURLContentPart | MediaContentPart | SourceContentPart | TextContentPart] | str:
                try:
                    if not isinstance(data, list):
                        raise TypeError()
                    componentsschemas_chat_message_content_type_1 = []
                    _componentsschemas_chat_message_content_type_1 = data
                    for (
                        componentsschemas_chat_message_content_type_1_item_data
                    ) in _componentsschemas_chat_message_content_type_1:

                        def _parse_componentsschemas_chat_message_content_type_1_item(
                            data: object,
                        ) -> ImageURLContentPart | MediaContentPart | SourceContentPart | TextContentPart:
                            try:
                                if not isinstance(data, dict):
                                    raise TypeError()
                                componentsschemas_content_part_type_0 = TextContentPart.from_dict(data)

                                return componentsschemas_content_part_type_0
                            except (TypeError, ValueError, AttributeError, KeyError):
                                pass
                            try:
                                if not isinstance(data, dict):
                                    raise TypeError()
                                componentsschemas_content_part_type_1 = ImageURLContentPart.from_dict(data)

                                return componentsschemas_content_part_type_1
                            except (TypeError, ValueError, AttributeError, KeyError):
                                pass
                            try:
                                if not isinstance(data, dict):
                                    raise TypeError()
                                componentsschemas_content_part_type_2 = MediaContentPart.from_dict(data)

                                return componentsschemas_content_part_type_2
                            except (TypeError, ValueError, AttributeError, KeyError):
                                pass
                            if not isinstance(data, dict):
                                raise TypeError()
                            componentsschemas_content_part_type_3 = SourceContentPart.from_dict(data)

                            return componentsschemas_content_part_type_3

                        componentsschemas_chat_message_content_type_1_item = (
                            _parse_componentsschemas_chat_message_content_type_1_item(
                                componentsschemas_chat_message_content_type_1_item_data
                            )
                        )

                        componentsschemas_chat_message_content_type_1.append(
                            componentsschemas_chat_message_content_type_1_item
                        )

                    return componentsschemas_chat_message_content_type_1
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                return cast(
                    list[ImageURLContentPart | MediaContentPart | SourceContentPart | TextContentPart] | str, data
                )

            documents_item = _parse_documents_item(documents_item_data)

            documents.append(documents_item)

        inference_rerank_request = cls(
            model=model,
            query=query,
            documents=documents,
        )

        return inference_rerank_request
