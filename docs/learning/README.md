# Learning Notes

Standalone study notes written while building this project. They explain
general concepts (embeddings, vector DBs, RAG patterns, data contracts,
prompt engineering) and are **not** documentation of the current system —
some predate the v1 overhaul and describe approaches that were since
replaced (e.g. `map_reduce_summarization.md` describes the per-user
map-reduce brief that ADR-5 replaced with topic-centric modules).

For current system docs see [`../ARCHITECTURE.md`](../ARCHITECTURE.md).

- `transformers.md` — encoder vs decoder models, sentence embeddings
- `vector_databases.md` / `scaling_vector_dbs.md` — vector DB fundamentals and scaling
- `hybrid_search_metadata.md` — combining semantic search with metadata filters
- `rag_best_practices.md` / `rag_and_query_translation.md` — RAG patterns
- `map_reduce_summarization.md` — map-reduce summarization (superseded by ADR-5)
- `prompt_engineering.md` — prompting smaller local models
- `structured_outputs.md` — schema-constrained LLM output
- `data_contracts.md` — typed contracts between services
