"""Knowledge base (phase 4): weekly ServiceNow export -> PDF -> parsed + enriched
incidents -> hybrid (dense + BM25) index in S3 `kb/` -> retriever / incident-history MCP.

Modules stay import-light: heavy libraries (reportlab, pdfplumber, faiss, fastembed) are
imported inside the functions that need them.
"""
