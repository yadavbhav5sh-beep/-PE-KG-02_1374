import json
import re
import databricks.sdk as sdk
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
import mlflow.pyfunc

INDEX_NAME = "kavach_exam.ai.policy_clauses_index"
GENERATOR = "databricks-meta-llama-3-3-70b-instruct"
ALLOWED_DOCS = {
    "KGI-PCP-2026", "KGI-CLM-2026", "KGI-RSA-2026",
    "KGI-SAOD-2026", "KGI-TPO-2026", "KGI-ZD-2026"
}
FALLBACK = ("The six supplied policy documents do not answer this question. "
            "Please refer the customer to Kavach for confirmation.")

class PolicyWordingAssistant(mlflow.pyfunc.PythonModel):
    def __init__(self):
        self.w = sdk.WorkspaceClient()

    def _sources(self, question):
        response = self.w.vector_search_indexes.query_index(
            INDEX_NAME,
            columns=["chunk_id", "doc_code", "clause_no", "text"],
            query_text=question,
            num_results=8,
            query_type="HYBRID",
        )
        rows = []
        for row in response.result.data_array:
            chunk_id, doc_code, clause_no, text = row[:4]
            if doc_code in ALLOWED_DOCS:
                rows.append({
                    "chunk_id": chunk_id, "doc_code": doc_code,
                    "clause_no": clause_no, "text": text,
                })
        return rows

    def _ask(self, question):
        sources = self._sources(question)
        if not sources:
            return {"answer": FALLBACK, "citations": [], "supported": False}
        context = "\n\n".join(
            f"[S{i}] DOCUMENT {s['doc_code']} CLAUSE {s['clause_no']}\n{s['text']}"
            for i, s in enumerate(sources, 1)
        )
        system = (
            "You are a Kavach customer-service policy-wording assistant. "
            "Use ONLY the numbered retrieved policy text. Do not use external knowledge or infer unstated terms. "
            "Answer completely: include material amounts, timing, policy types, and any stated conditions, exceptions or consequences. "
            "Do not add unrelated detail. Return compact JSON only: {\"answer\": string, \"citations\": [{\"doc_code\": string, "
            "\"clause_no\": string, \"source_ref\": string}], \"supported\": boolean}. "
            "If the text does not contain the answer, set supported=false and answer: " + FALLBACK +
            " Citations must only use source_ref values present in the retrieved text and must be required to support the answer."
        )
        user = f"Customer question: {question}\n\nRetrieved policy text:\n{context}"
        result = self.w.serving_endpoints.query(
            GENERATOR,
            messages=[
                ChatMessage(role=ChatMessageRole.SYSTEM, content=system),
                ChatMessage(role=ChatMessageRole.USER, content=user),
            ],
            max_tokens=700,
            temperature=0.0,
        )
        raw = result.choices[0].message.content
        raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw.strip()).strip()
        try:
            data = json.loads(raw)
        except Exception:
            return {"answer": FALLBACK, "citations": [], "supported": False}
        valid = []
        by_ref = {f"S{i}": s for i, s in enumerate(sources, 1)}
        for c in data.get("citations", []):
            s = by_ref.get(str(c.get("source_ref")))
            if s and c.get("doc_code") == s["doc_code"] and c.get("clause_no") == s["clause_no"]:
                valid.append({
                    "doc_code": s["doc_code"], "clause_no": s["clause_no"],
                    "source_ref": str(c.get("source_ref")),
                })
        if not data.get("supported") or not data.get("answer") or not valid:
            return {"answer": FALLBACK, "citations": [], "supported": False}
        return {"answer": str(data["answer"]), "citations": valid, "supported": True}

    def predict(self, context, model_input):
        if isinstance(model_input, str):
            return self._ask(model_input)
        return [self._ask(x["question"]) for x in model_input]
