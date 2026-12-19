# Bucklite Python RAG Store Example

Stores documents in `vault.fs` and packed float32 embedding vectors in synced SQLite BLOBs, then retrieves the top matching passage using `vault.fs.read_range`.

```bash
../../bindings/python/.venv/bin/python rag_store.py
```
