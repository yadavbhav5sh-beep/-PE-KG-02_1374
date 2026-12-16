import json
import re
import databricks.sdk as sdk
import pandas as pd
from pyspark.sql import functions as F

SOURCE = "/Volumes/kavach_exam/bronze/landing/kavach_practice_dataset/documents/policy_wordings/"
TABLE = "kavach_exam.ai.policy_clauses"
INDEX = "kavach_exam.ai.policy_clauses_index"

parsed_rows = spark.sql(
    "SELECT _metadata.file_name AS file_name, "
    "ai_parse_document(content, MAP('version', '2.0')) AS parsed "
    f"FROM read_files('{SOURCE}', format=>'binaryFile')"
).collect()
records = []
for row in parsed_rows:
    doc = json.loads(str(row.parsed))
    elements = doc.get("document", {}).get("elements", [])
    doc_code = None
    for e in elements:
        if e.get("type") == "text" and "Document " in (e.get("content") or ""):
            m = re.search(r"Document ([A-Z]+-[A-Z]+-\d+)", e.get("content") or "")
            if m:
                doc_code = m.group(1)
    current_clause = None
    current_section = ""
    schedules = {}
    text_parts = {}
    for e in elements:
        kind = e.get("type")
        content = e.get("content") or ""
        if not content or kind in ["page_header", "title", "footnote", "page_number"]:
            continue
        if kind == "text" and content.startswith("Document "):
            continue
        cmatch = re.match(r"(\d+\.\d+)", content.strip())
        if kind == "section_header":
            current_section = content.strip()
            if cmatch:
                current_clause = cmatch.group(1)
            continue
        if kind == "text":
            parts = re.split(
                r"(?<=[.!?])\s+(?=\d+\.\d+\s+[A-Z])|(?<=\n)(?=\d+\.\d+\s+[A-Z])",
                content.strip()
            )
            for segment in parts:
                segment = segment.strip()
                if not segment:
                    continue
                c = re.match(r"(\d+\.\d+)\s+[A-Z]", segment)
                if c:
                    current_clause = c.group(1)
                if not current_clause:
                    continue
                text_parts.setdefault(current_clause, "")
                if text_parts[current_clause]:
                    text_parts[current_clause] += " "
                text_parts[current_clause] += segment
        elif kind == "table" and current_clause:
            schedules[current_clause] = schedules.get(current_clause, 0) + 1
            ordinal = schedules[current_clause]
            suffix = "" if ordinal == 1 else f"-{ordinal}"
            records.append((
                f"{doc_code}-{current_clause}-schedule{suffix}", doc_code, current_clause,
                current_section, "schedule", content
            ))
    for clause, text in text_parts.items():
        records.append((
            f"{doc_code}-{clause}-text", doc_code, clause,
            current_section, "clause", text.strip()
        ))
records.sort(key=lambda r: (r[1], r[2], r[4], r[0]))
df = spark.createDataFrame(pd.DataFrame(records, columns=[
    "chunk_id", "doc_code", "clause_no", "section_title", "source_kind", "text"
])).withColumn("updated_at", F.current_timestamp())
df.write.mode("overwrite").saveAsTable(TABLE)
client = sdk.WorkspaceClient()
client.vector_search_indexes.sync_index(INDEX)
print(f"Refreshed {len(records)} unique clauses/tables and triggered index sync")
