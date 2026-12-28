from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

from ..models.inference_decide_request_context_version import InferenceDecideRequestContextVersion
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.choice_decision_question import ChoiceDecisionQuestion
    from ..models.decision_evidence_message import DecisionEvidenceMessage
    from ..models.decision_input import DecisionInput
    from ..models.embedding_decision_options import EmbeddingDecisionOptions
    from ..models.inference_decide_long_document import InferenceDecideLongDocument
    from ..models.multi_choice_decision_question import MultiChoiceDecisionQuestion
    from ..models.predicate_decision_question import PredicateDecisionQuestion
    from ..models.score_decision_question import ScoreDecisionQuestion


T = TypeVar("T", bound="InferenceDecideRequest")


@_attrs_define
class InferenceDecideRequest:
    """Supply exactly one of input (single evidence item) or inputs (ordered Antfly batch extension; hosted typed deciders
    also accept multimodal evidence per item). Question names must be unique. Single text and named question arrays
    follow OpenAI Decisions conventions; local models support text input and string choice values. Request bodies are
    bounded at 16 MiB.

        Attributes:
            model (str):
            questions (list[ChoiceDecisionQuestion | MultiChoiceDecisionQuestion | PredicateDecisionQuestion |
                ScoreDecisionQuestion]):
            context_version (InferenceDecideRequestContextVersion | Unset): Explicit shared-context transport version.
                Requires batched inputs and contexts; unknown versions are rejected.
            contexts (list[str] | Unset): Shared immutable context strings referenced by context_index. Requires
                context_version 1. Total expanded input bytes are limited to 16 MiB.
            model_identity (str | Unset): Pin the exact EmbeddingGemma 2 assets and embedding recipe.
            input_ (list[DecisionEvidenceMessage] | str | Unset): Text or ordered user messages containing text and images.
                Named OpenAI and Jev deciders and constrained generators accept messages. Generated image decisions require a
                model that supports both images and constrained output; native, Gemini, and Vertex generators require inline
                images and automatic detail. On CUDA, Perplexity Decider v1.2 (Flash and 27B) and GLiDE-27B accept text strings
                and ordered user messages with text or up to eight inline still images per item. Other native trained and
                embedding deciders require text strings. Evidence is limited to 1 MiB per item and 16 MiB across a batch. Hosted
                deciders accept at most 128 images per item. Jev requires inline PNG/JPEG data URLs and detail auto; OpenAI also
                accepts public HTTP(S) image URLs and WebP/GIF. Audio, files, tools, and non-user roles are unsupported.
            inputs (list[DecisionInput] | Unset):
            long_document (InferenceDecideLongDocument | Unset): Explicit windowing for qualified boundary decision models.
                Span and embedding decision models reject window mode. Omission preserves rejection of over-limit text.
            embedding_options (EmbeddingDecisionOptions | Unset): Request-wide embedding geometry defaults. Acceptance
                thresholds and calibration belong to individual questions.
    """

    model: str
    questions: list[
        ChoiceDecisionQuestion | MultiChoiceDecisionQuestion | PredicateDecisionQuestion | ScoreDecisionQuestion
    ]
    context_version: InferenceDecideRequestContextVersion | Unset = UNSET
    contexts: list[str] | Unset = UNSET
    model_identity: str | Unset = UNSET
    input_: list[DecisionEvidenceMessage] | str | Unset = UNSET
    inputs: list[DecisionInput] | Unset = UNSET
    long_document: InferenceDecideLongDocument | Unset = UNSET
    embedding_options: EmbeddingDecisionOptions | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        from ..models.choice_decision_question import ChoiceDecisionQuestion
        from ..models.multi_choice_decision_question import MultiChoiceDecisionQuestion
        from ..models.score_decision_question import ScoreDecisionQuestion

        model = self.model

        questions = []
        for questions_item_data in self.questions:
            questions_item: dict[str, Any]
            if isinstance(questions_item_data, ChoiceDecisionQuestion):
                questions_item = questions_item_data.to_dict()
            elif isinstance(questions_item_data, MultiChoiceDecisionQuestion):
                questions_item = questions_item_data.to_dict()
            elif isinstance(questions_item_data, ScoreDecisionQuestion):
                questions_item = questions_item_data.to_dict()
            else:
                questions_item = questions_item_data.to_dict()

            questions.append(questions_item)

        context_version: int | Unset = UNSET
        if not isinstance(self.context_version, Unset):
            context_version = self.context_version.value

        contexts: list[str] | Unset = UNSET
        if not isinstance(self.contexts, Unset):
            contexts = self.contexts

        model_identity = self.model_identity

        input_: list[dict[str, Any]] | str | Unset
        if isinstance(self.input_, Unset):
            input_ = UNSET
        elif isinstance(self.input_, list):
            input_ = []
            for componentsschemas_decision_evidence_type_1_item_data in self.input_:
                componentsschemas_decision_evidence_type_1_item = (
                    componentsschemas_decision_evidence_type_1_item_data.to_dict()
                )
                input_.append(componentsschemas_decision_evidence_type_1_item)

        else:
            input_ = self.input_

        inputs: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.inputs, Unset):
            inputs = []
            for inputs_item_data in self.inputs:
                inputs_item = inputs_item_data.to_dict()
                inputs.append(inputs_item)

        long_document: dict[str, Any] | Unset = UNSET
        if not isinstance(self.long_document, Unset):
            long_document = self.long_document.to_dict()

        embedding_options: dict[str, Any] | Unset = UNSET
        if not isinstance(self.embedding_options, Unset):
            embedding_options = self.embedding_options.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "model": model,
                "questions": questions,
            }
        )
        if context_version is not UNSET:
            field_dict["context_version"] = context_version
        if contexts is not UNSET:
            field_dict["contexts"] = contexts
        if model_identity is not UNSET:
            field_dict["model_identity"] = model_identity
        if input_ is not UNSET:
            field_dict["input"] = input_
        if inputs is not UNSET:
            field_dict["inputs"] = inputs
        if long_document is not UNSET:
            field_dict["long_document"] = long_document
        if embedding_options is not UNSET:
            field_dict["embedding_options"] = embedding_options

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.choice_decision_question import ChoiceDecisionQuestion
        from ..models.decision_evidence_message import DecisionEvidenceMessage
        from ..models.decision_input import DecisionInput
        from ..models.embedding_decision_options import EmbeddingDecisionOptions
        from ..models.inference_decide_long_document import InferenceDecideLongDocument
        from ..models.multi_choice_decision_question import MultiChoiceDecisionQuestion
        from ..models.predicate_decision_question import PredicateDecisionQuestion
        from ..models.score_decision_question import ScoreDecisionQuestion

        d = dict(src_dict)
        model = d.pop("model")

        questions = []
        _questions = d.pop("questions")
        for questions_item_data in _questions:

            def _parse_questions_item(
                data: object,
            ) -> (
                ChoiceDecisionQuestion | MultiChoiceDecisionQuestion | PredicateDecisionQuestion | ScoreDecisionQuestion
            ):
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_inference_decide_question_type_0 = ChoiceDecisionQuestion.from_dict(data)

                    return componentsschemas_inference_decide_question_type_0
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_inference_decide_question_type_1 = MultiChoiceDecisionQuestion.from_dict(data)

                    return componentsschemas_inference_decide_question_type_1
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                try:
                    if not isinstance(data, dict):
                        raise TypeError()
                    componentsschemas_inference_decide_question_type_2 = ScoreDecisionQuestion.from_dict(data)

                    return componentsschemas_inference_decide_question_type_2
                except (TypeError, ValueError, AttributeError, KeyError):
                    pass
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_inference_decide_question_type_3 = PredicateDecisionQuestion.from_dict(data)

                return componentsschemas_inference_decide_question_type_3

            questions_item = _parse_questions_item(questions_item_data)

            questions.append(questions_item)

        _context_version = d.pop("context_version", UNSET)
        context_version: InferenceDecideRequestContextVersion | Unset
        if isinstance(_context_version, Unset):
            context_version = UNSET
        else:
            context_version = InferenceDecideRequestContextVersion(_context_version)

        contexts = cast(list[str], d.pop("contexts", UNSET))

        model_identity = d.pop("model_identity", UNSET)

        def _parse_input_(data: object) -> list[DecisionEvidenceMessage] | str | Unset:
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, list):
                    raise TypeError()
                componentsschemas_decision_evidence_type_1 = []
                _componentsschemas_decision_evidence_type_1 = data
                for componentsschemas_decision_evidence_type_1_item_data in _componentsschemas_decision_evidence_type_1:
                    componentsschemas_decision_evidence_type_1_item = DecisionEvidenceMessage.from_dict(
                        componentsschemas_decision_evidence_type_1_item_data
                    )

                    componentsschemas_decision_evidence_type_1.append(componentsschemas_decision_evidence_type_1_item)

                return componentsschemas_decision_evidence_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(list[DecisionEvidenceMessage] | str | Unset, data)

        input_ = _parse_input_(d.pop("input", UNSET))

        _inputs = d.pop("inputs", UNSET)
        inputs: list[DecisionInput] | Unset = UNSET
        if _inputs is not UNSET:
            inputs = []
            for inputs_item_data in _inputs:
                inputs_item = DecisionInput.from_dict(inputs_item_data)

                inputs.append(inputs_item)

        _long_document = d.pop("long_document", UNSET)
        long_document: InferenceDecideLongDocument | Unset
        if isinstance(_long_document, Unset):
            long_document = UNSET
        else:
            long_document = InferenceDecideLongDocument.from_dict(_long_document)

        _embedding_options = d.pop("embedding_options", UNSET)
        embedding_options: EmbeddingDecisionOptions | Unset
        if isinstance(_embedding_options, Unset):
            embedding_options = UNSET
        else:
            embedding_options = EmbeddingDecisionOptions.from_dict(_embedding_options)

        inference_decide_request = cls(
            model=model,
            questions=questions,
            context_version=context_version,
            contexts=contexts,
            model_identity=model_identity,
            input_=input_,
            inputs=inputs,
            long_document=long_document,
            embedding_options=embedding_options,
        )

        return inference_decide_request
