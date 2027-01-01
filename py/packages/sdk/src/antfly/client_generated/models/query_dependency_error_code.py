from enum import StrEnum


class QueryDependencyErrorCode(StrEnum):
    AMBIGUOUS_SEMANTIC_INDEX = "ambiguous_semantic_index"
    AMBIGUOUS_TEXT_INDEX = "ambiguous_text_index"
    DECISION_LIMIT_EXCEEDED = "decision_limit_exceeded"
    DECISION_PROVIDER_UNAVAILABLE = "decision_provider_unavailable"
    DECISION_RATE_LIMITED = "decision_rate_limited"
    DECISION_UPSTREAM_FAILURE = "decision_upstream_failure"
    EMBEDDING_INDEX_NOT_FOUND = "embedding_index_not_found"
    GENERATOR_TRANSPORT_FAILURE = "generator_transport_failure"
    INDEX_NOT_FOUND = "index_not_found"
    INVALID_DECISION_EVALUATION = "invalid_decision_evaluation"
    QUERY_EMBEDDING_INPUT_TOO_LARGE = "query_embedding_input_too_large"
    QUERY_EMBEDDING_OVERLOADED = "query_embedding_overloaded"
    QUERY_EMBEDDING_RATE_LIMITED = "query_embedding_rate_limited"
    QUERY_EMBEDDING_UPSTREAM_FAILURE = "query_embedding_upstream_failure"
    QUERY_TIMEOUT = "query_timeout"
    RERANKER_RATE_LIMITED = "reranker_rate_limited"
    RERANKER_UPSTREAM_FAILURE = "reranker_upstream_failure"
    SECRET_NOT_FOUND = "secret_not_found"
    SEMANTIC_INDEX_REQUIRED = "semantic_index_required"
    VALUE_VERIFICATION_LIMIT_EXCEEDED = "value_verification_limit_exceeded"
    VALUE_VERIFICATION_REQUIRES_SCAN = "value_verification_requires_scan"

    def __str__(self) -> str:
        return str(self.value)
