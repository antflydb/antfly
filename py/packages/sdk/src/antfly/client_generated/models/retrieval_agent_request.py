from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.agent_context_management import AgentContextManagement
    from ..models.agent_decision import AgentDecision
    from ..models.agent_usage_budget import AgentUsageBudget
    from ..models.chain_link import ChainLink
    from ..models.chat_message import ChatMessage
    from ..models.chat_tools_config import ChatToolsConfig
    from ..models.filter_spec import FilterSpec
    from ..models.generator_config import GeneratorConfig
    from ..models.query_request import QueryRequest
    from ..models.retrieval_agent_steps import RetrievalAgentSteps


T = TypeVar("T", bound="RetrievalAgentRequest")


@_attrs_define
class RetrievalAgentRequest:
    """Request for the retrieval agent. Queries define which tables and indexes
    to search, each as an ordinary QueryRequest. Optional tree or graph exploration
    is configured by steps.retrieval.navigation, targeting one query by index.

    **Pipeline mode** (default, max_internal_iterations=0): Queries are executed
    directly without an LLM tool-calling loop.

    **Agentic mode** (max_internal_iterations > 0): The LLM decides which tools to
    call, using the queries to determine available tables and indexes. A query
    may contain only a table scope and caller constraints: build_query delegates
    to the query-builder agent, then search executes its validated QueryRequest.
    Refinements use the same canonical full-DSL validator, not keyword substitution.

    Authenticated row filters are enforced on every initial and generated
    operation in both modes, including scans, aggregates, and graph/tree
    traversal. They cannot be replaced or weakened by model tool arguments.

        Attributes:
            query (str): User's natural language query Example: How do I configure OAuth?.
            queries (list[QueryRequest]): Queries to execute. Each query carries its own table via the
                QueryRequest table field.

                In pipeline mode (max_internal_iterations=0), these are executed directly.
                In agentic mode, these declare which table and indexes are available.

                `filter_query` and `exclusion_query` are mandatory table predicates
                for retrieval-agent execution. Predicates declared by any query for
                a table are conjoined (or unioned for exclusions) and applied to
                every initial query, generated refinement, probe, aggregation,
                graph/tree traversal, root scan, and follow-up for that table.
                They cannot be weakened by generated operations.
                 Example: [{'table': 'docs', 'semantic_search': 'How do I configure OAuth?', 'indexes': ['doc_embeddings'],
                'limit': 10}].
            context_management (AgentContextManagement | Unset): Opt-in conversation/evidence preparation before agent model
                calls. The
                summarizer uses the same GeneratorConfig, secrets and provider dispatch
                as generation; omitted summarizer inherits the effective generator
                (the first link when a chain is configured). Summary calls have no
                fallback or retries and consume the agent's model-call budget.
                A remote summarizer receives the selected conversation and tool evidence.
                Input accounting conservatively charges serialized UTF-8 bytes plus
                framing and tool schemas. Configure windows supported by both models.
                Failure returns a typed error without replacing authoritative history.
                Derived memory is request-local; continuations supply authoritative
                history/research_state and are prepared again. This does not alter KV caches.
            usage_budget (AgentUsageBudget | Unset): Optional token and cost caps for one agent request. Every model call
                reserves its worst case (estimated input plus its output limit, at the
                highest rate of any chain link) before it is sent and settles to the
                provider's reported usage afterwards, so spent plus reserved never
                exceeds a cap. A tool loop that reaches a cap stops like one that
                exhausts its call budget.
            messages (list[ChatMessage] | Unset): Optional conversational context for the current turn. Decisions remain the
                authoritative continuation input for bounded agent interactions.
            agent_knowledge (str | Unset): Domain-specific knowledge to include in the agent's system prompt.
                Useful for providing context about the document collection.
                 Example: This collection contains API documentation for the Acme product suite..
            accumulated_filters (list[FilterSpec] | Unset): Mandatory filters from prior interactions. These are converted
                to
                structured Antfly predicates and applied to every table and every
                search tool invocation, including generated follow-ups, graph/tree
                traversal, aggregations, and root scans.
            session_id (str | Unset): Correlation identifier for a bounded agent interaction. This is echoed back to the
                client and does not imply server-side session persistence.
            decisions (list[AgentDecision] | Unset): Structured answers provided by the user as part of client-carried
                continuation.
            interactive (bool | Unset): If true, the agent may return clarification questions when needed. Default: True.
            max_internal_iterations (int | Unset): Maximum number of model-generation rounds across retrieval and any
                delegated query-builder calls. All calls share the request deadline
                and cancellation. Tool calls are additionally capped at 20 overall.

                - 0: Pipeline mode — execute provided queries directly, no LLM loop
                - 1+: Agentic mode — LLM decides which tools to call
                 Default: 0.
            max_user_clarifications (int | Unset): Maximum number of clarification turns the agent may request from the
                user.
            require_decision_after (int | Unset): Force a user-facing decision after this many unresolved internal passes.
            max_context_tokens (int | Unset): Maximum tokens for document context in tool responses. Documents
                exceeding this limit are pruned to fit.
            reserve_tokens (int | Unset): Tokens to reserve for system prompt, answer generation, and other overhead.
                Subtracted from max_context_tokens to determine available context budget.
                Defaults to 4000 if max_context_tokens is set.
                 Default: 4000. Example: 4000.
            stream (bool | Unset): Enable SSE streaming vs JSON response Default: True.
            generator (GeneratorConfig | Unset): A unified configuration for a generative AI provider.
                 Example: {'provider': 'openai', 'model': 'gpt-4.1', 'temperature': 0.7, 'max_tokens': 2048}.
            chain (list[ChainLink] | Unset): Chain of generators
            tools (ChatToolsConfig | Unset): Configuration for retrieval agent tools.

                If `enabled_tools` is empty/omitted, retrieval agents default to all retrieval tools
                available for the request. Explicit retrieval policies should use semantic_search
                for vector retrieval.

                For models that don't support native tool calling (e.g., Ollama),
                a prompt-based fallback is used with structured output parsing.
            steps (RetrievalAgentSteps | Unset): Configuration for the retrieval agent's pipeline steps and tool-use
                behavior.
                Each step can have its own generator (or chain of generators) and step-specific options.
                If a step is not configured, it is skipped (retrieval always runs).
            document_renderer (str | Unset): Handlebars template that renders each retrieved document in the
                generation prompt. Requires steps.generation to be set.

                The template is rendered once per hit against `{id, score, fields}`,
                where `fields` is the hit's source. When omitted, each document's
                fields are encoded as TOON (Token-Oriented Object Notation), which
                carries the same structure as JSON in fewer tokens.

                Helpers: `encodeToon` (options `indent`, 1 to 16, default 2; and
                `delimiter`: `comma`, `tab`, or `pipe`), `scrubHtml`, `eq`, and
                `media`. Values in `{{...}}` are HTML-escaped; use `{{{...}}}` for
                raw text.

                Examples:
                - `{{encodeToon this.fields}}`
                - `{{encodeToon this.fields delimiter="tab"}}`
                - `Title: {{{this.fields.title}}}`
                 Example: {{encodeToon this.fields}}.
    """

    query: str
    queries: list[QueryRequest]
    context_management: AgentContextManagement | Unset = UNSET
    usage_budget: AgentUsageBudget | Unset = UNSET
    messages: list[ChatMessage] | Unset = UNSET
    agent_knowledge: str | Unset = UNSET
    accumulated_filters: list[FilterSpec] | Unset = UNSET
    session_id: str | Unset = UNSET
    decisions: list[AgentDecision] | Unset = UNSET
    interactive: bool | Unset = True
    max_internal_iterations: int | Unset = 0
    max_user_clarifications: int | Unset = UNSET
    require_decision_after: int | Unset = UNSET
    max_context_tokens: int | Unset = UNSET
    reserve_tokens: int | Unset = 4000
    stream: bool | Unset = True
    generator: GeneratorConfig | Unset = UNSET
    chain: list[ChainLink] | Unset = UNSET
    tools: ChatToolsConfig | Unset = UNSET
    steps: RetrievalAgentSteps | Unset = UNSET
    document_renderer: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        query = self.query

        queries = []
        for queries_item_data in self.queries:
            queries_item = queries_item_data.to_dict()
            queries.append(queries_item)

        context_management: dict[str, Any] | Unset = UNSET
        if not isinstance(self.context_management, Unset):
            context_management = self.context_management.to_dict()

        usage_budget: dict[str, Any] | Unset = UNSET
        if not isinstance(self.usage_budget, Unset):
            usage_budget = self.usage_budget.to_dict()

        messages: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.messages, Unset):
            messages = []
            for messages_item_data in self.messages:
                messages_item = messages_item_data.to_dict()
                messages.append(messages_item)

        agent_knowledge = self.agent_knowledge

        accumulated_filters: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.accumulated_filters, Unset):
            accumulated_filters = []
            for accumulated_filters_item_data in self.accumulated_filters:
                accumulated_filters_item = accumulated_filters_item_data.to_dict()
                accumulated_filters.append(accumulated_filters_item)

        session_id = self.session_id

        decisions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.decisions, Unset):
            decisions = []
            for decisions_item_data in self.decisions:
                decisions_item = decisions_item_data.to_dict()
                decisions.append(decisions_item)

        interactive = self.interactive

        max_internal_iterations = self.max_internal_iterations

        max_user_clarifications = self.max_user_clarifications

        require_decision_after = self.require_decision_after

        max_context_tokens = self.max_context_tokens

        reserve_tokens = self.reserve_tokens

        stream = self.stream

        generator: dict[str, Any] | Unset = UNSET
        if not isinstance(self.generator, Unset):
            generator = self.generator.to_dict()

        chain: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.chain, Unset):
            chain = []
            for chain_item_data in self.chain:
                chain_item = chain_item_data.to_dict()
                chain.append(chain_item)

        tools: dict[str, Any] | Unset = UNSET
        if not isinstance(self.tools, Unset):
            tools = self.tools.to_dict()

        steps: dict[str, Any] | Unset = UNSET
        if not isinstance(self.steps, Unset):
            steps = self.steps.to_dict()

        document_renderer = self.document_renderer

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "query": query,
                "queries": queries,
            }
        )
        if context_management is not UNSET:
            field_dict["context_management"] = context_management
        if usage_budget is not UNSET:
            field_dict["usage_budget"] = usage_budget
        if messages is not UNSET:
            field_dict["messages"] = messages
        if agent_knowledge is not UNSET:
            field_dict["agent_knowledge"] = agent_knowledge
        if accumulated_filters is not UNSET:
            field_dict["accumulated_filters"] = accumulated_filters
        if session_id is not UNSET:
            field_dict["session_id"] = session_id
        if decisions is not UNSET:
            field_dict["decisions"] = decisions
        if interactive is not UNSET:
            field_dict["interactive"] = interactive
        if max_internal_iterations is not UNSET:
            field_dict["max_internal_iterations"] = max_internal_iterations
        if max_user_clarifications is not UNSET:
            field_dict["max_user_clarifications"] = max_user_clarifications
        if require_decision_after is not UNSET:
            field_dict["require_decision_after"] = require_decision_after
        if max_context_tokens is not UNSET:
            field_dict["max_context_tokens"] = max_context_tokens
        if reserve_tokens is not UNSET:
            field_dict["reserve_tokens"] = reserve_tokens
        if stream is not UNSET:
            field_dict["stream"] = stream
        if generator is not UNSET:
            field_dict["generator"] = generator
        if chain is not UNSET:
            field_dict["chain"] = chain
        if tools is not UNSET:
            field_dict["tools"] = tools
        if steps is not UNSET:
            field_dict["steps"] = steps
        if document_renderer is not UNSET:
            field_dict["document_renderer"] = document_renderer

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.agent_context_management import AgentContextManagement
        from ..models.agent_decision import AgentDecision
        from ..models.agent_usage_budget import AgentUsageBudget
        from ..models.chain_link import ChainLink
        from ..models.chat_message import ChatMessage
        from ..models.chat_tools_config import ChatToolsConfig
        from ..models.filter_spec import FilterSpec
        from ..models.generator_config import GeneratorConfig
        from ..models.query_request import QueryRequest
        from ..models.retrieval_agent_steps import RetrievalAgentSteps

        d = dict(src_dict)
        query = d.pop("query")

        queries = []
        _queries = d.pop("queries")
        for queries_item_data in _queries:
            queries_item = QueryRequest.from_dict(queries_item_data)

            queries.append(queries_item)

        _context_management = d.pop("context_management", UNSET)
        context_management: AgentContextManagement | Unset
        if isinstance(_context_management, Unset):
            context_management = UNSET
        else:
            context_management = AgentContextManagement.from_dict(_context_management)

        _usage_budget = d.pop("usage_budget", UNSET)
        usage_budget: AgentUsageBudget | Unset
        if isinstance(_usage_budget, Unset):
            usage_budget = UNSET
        else:
            usage_budget = AgentUsageBudget.from_dict(_usage_budget)

        _messages = d.pop("messages", UNSET)
        messages: list[ChatMessage] | Unset = UNSET
        if _messages is not UNSET:
            messages = []
            for messages_item_data in _messages:
                messages_item = ChatMessage.from_dict(messages_item_data)

                messages.append(messages_item)

        agent_knowledge = d.pop("agent_knowledge", UNSET)

        _accumulated_filters = d.pop("accumulated_filters", UNSET)
        accumulated_filters: list[FilterSpec] | Unset = UNSET
        if _accumulated_filters is not UNSET:
            accumulated_filters = []
            for accumulated_filters_item_data in _accumulated_filters:
                accumulated_filters_item = FilterSpec.from_dict(accumulated_filters_item_data)

                accumulated_filters.append(accumulated_filters_item)

        session_id = d.pop("session_id", UNSET)

        _decisions = d.pop("decisions", UNSET)
        decisions: list[AgentDecision] | Unset = UNSET
        if _decisions is not UNSET:
            decisions = []
            for decisions_item_data in _decisions:
                decisions_item = AgentDecision.from_dict(decisions_item_data)

                decisions.append(decisions_item)

        interactive = d.pop("interactive", UNSET)

        max_internal_iterations = d.pop("max_internal_iterations", UNSET)

        max_user_clarifications = d.pop("max_user_clarifications", UNSET)

        require_decision_after = d.pop("require_decision_after", UNSET)

        max_context_tokens = d.pop("max_context_tokens", UNSET)

        reserve_tokens = d.pop("reserve_tokens", UNSET)

        stream = d.pop("stream", UNSET)

        _generator = d.pop("generator", UNSET)
        generator: GeneratorConfig | Unset
        if isinstance(_generator, Unset):
            generator = UNSET
        else:
            generator = GeneratorConfig.from_dict(_generator)

        _chain = d.pop("chain", UNSET)
        chain: list[ChainLink] | Unset = UNSET
        if _chain is not UNSET:
            chain = []
            for chain_item_data in _chain:
                chain_item = ChainLink.from_dict(chain_item_data)

                chain.append(chain_item)

        _tools = d.pop("tools", UNSET)
        tools: ChatToolsConfig | Unset
        if isinstance(_tools, Unset):
            tools = UNSET
        else:
            tools = ChatToolsConfig.from_dict(_tools)

        _steps = d.pop("steps", UNSET)
        steps: RetrievalAgentSteps | Unset
        if isinstance(_steps, Unset):
            steps = UNSET
        else:
            steps = RetrievalAgentSteps.from_dict(_steps)

        document_renderer = d.pop("document_renderer", UNSET)

        retrieval_agent_request = cls(
            query=query,
            queries=queries,
            context_management=context_management,
            usage_budget=usage_budget,
            messages=messages,
            agent_knowledge=agent_knowledge,
            accumulated_filters=accumulated_filters,
            session_id=session_id,
            decisions=decisions,
            interactive=interactive,
            max_internal_iterations=max_internal_iterations,
            max_user_clarifications=max_user_clarifications,
            require_decision_after=require_decision_after,
            max_context_tokens=max_context_tokens,
            reserve_tokens=reserve_tokens,
            stream=stream,
            generator=generator,
            chain=chain,
            tools=tools,
            steps=steps,
            document_renderer=document_renderer,
        )

        retrieval_agent_request.additional_properties = d
        return retrieval_agent_request

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
