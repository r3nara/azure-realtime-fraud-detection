
# AI Fraud Analytics Assistant â€“ Evaluation Report

## 1. Evaluation Overview

**Evaluation date:** 1 December 2026
**LLM:** Qwen 2.5 3B
**Embedding model:** sentence-transformers/all-MiniLM-L6-v2
**Vector database:** FAISS
**Retrieval strategy:** Hybrid retrieval using FAISS, BM25 and Reciprocal Rank Fusion
**Application:** Streamlit

The evaluation was conducted to assess the functional correctness of the AI Fraud Analytics Assistant across knowledge retrieval, analytical data queries and combined questions.

## 2. Evaluation Results

| Metric | Result |
|---|---:|
| Total questions | 10 |
| Passed | 10 |
| Review required | 0 |
| Errors | 0 |
| Pass rate | 100% |
| Total execution time | 119.47 seconds |
| Average response time | 11.95 seconds |

## 3. Test Coverage

| Category | Questions | Result |
|---|---:|---|
| Knowledge retrieval | 4 | Passed |
| Gold analytical queries | 3 | Passed |
| Combined reasoning | 2 | Passed |
| Unsupported question handling | 1 | Passed |
| **Total** | **10** | **Passed** |

## 4. Evaluation Criteria

The following checks were performed:

- Question routing: verifies the selected KNOWLEDGE, DATA or COMBINED route.
- Expected facts: checks whether expected information appears in the generated answer.
- Source references: checks whether the expected source-reference section is present.
- Abstention: checks whether the assistant avoids inventing an answer when information is unavailable.

## 5. Key Observations

1. The assistant successfully retrieved explanations from project documentation and Python source code.
2. Gold analytical queries returned the expected transaction metrics.
3. Combined questions used both analytical evidence and project documentation.
4. The assistant correctly indicated that the bank name was not available in project documentation.
5. The Streamlit application successfully integrated the existing RAG and analytical data components.

## 6. Limitations

- This is an initial functional benchmark with ten questions.
- Expected-fact checks use keyword matching and do not fully measure semantic correctness.
- Source-reference presence does not independently prove that every citation supports every generated claim.
- Response time depends on local hardware and model execution.
- Further testing with a larger question set is recommended.

## 7. Conclusion

The initial evaluation successfully demonstrated the three primary capabilities of the AI Fraud Analytics Assistant:

- Knowledge-based question answering.
- Analytical queries over Gold data.
- Combined answers using analytical and documentation evidence.

All ten benchmark questions passed the implemented evaluation checks.

The evaluation establishes a functional baseline for further development and portfolio demonstration.
