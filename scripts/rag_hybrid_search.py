
import json
import re
from pathlib import Path

import faiss
import numpy as np
from rank_bm25 import BM25Okapi
from sentence_transformers import SentenceTransformer


# ============================================================
# 1. CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"

INDEX_FILE = PROJECT_ROOT / "data" / "rag" / "faiss.index"

METADATA_FILE = (
    PROJECT_ROOT / "data" / "rag" / "vector_metadata.json"
)

TOP_K = 5

DENSE_CANDIDATES = 10
BM25_CANDIDATES = 10

RRF_K = 60


# ============================================================
# 2. TOKENIZATION FOR BM25
# ============================================================

def tokenize(text):
    """
    Convert text into lowercase tokens.

    Preserve important technical identifiers and values:

    F01
    cg-raw-archive
    ₹50,000
    50000
    """

    pattern = r"₹[\d,]+|[a-z0-9_]+(?:-[a-z0-9_]+)*|[\d,]+"

    return re.findall(pattern, text.lower())


# ============================================================
# 3. LOAD FAISS INDEX AND METADATA
# ============================================================

def load_vector_database():

    if not INDEX_FILE.exists():
        raise FileNotFoundError(
            f"FAISS index not found: {INDEX_FILE}"
        )

    if not METADATA_FILE.exists():
        raise FileNotFoundError(
            f"Metadata file not found: {METADATA_FILE}"
        )

    print("Loading FAISS index...")

    index = faiss.read_index(str(INDEX_FILE))

    print("Loading metadata...")

    with METADATA_FILE.open(
        "r",
        encoding="utf-8"
    ) as file:
        metadata = json.load(file)

    chunks = metadata["chunks"]

    if index.ntotal != len(chunks):
        raise ValueError(
            "FAISS index and metadata counts do not match."
        )

    if index.d != 384:
        raise ValueError(
            f"Unexpected vector dimension: {index.d}"
        )

    if metadata["model_name"] != MODEL_NAME:
        raise ValueError(
            "Embedding model does not match index metadata."
        )

    if metadata["vector_dimension"] != index.d:
        raise ValueError(
            "Metadata and FAISS vector dimensions do not match."
        )

    print("FAISS vectors:", index.ntotal)
    print("Metadata records:", len(chunks))
    print("Vector dimensions:", index.d)

    return index, chunks


# ============================================================
# 4. BUILD BM25 KEYWORD INDEX
# ============================================================

def build_bm25_index(chunks):

    print("\nBuilding BM25 keyword index...")

    tokenized_documents = [
        tokenize(chunk["content"])
        for chunk in chunks
    ]

    bm25 = BM25Okapi(tokenized_documents)

    print(
        "BM25 documents indexed:",
        len(tokenized_documents)
    )

    return bm25


# ============================================================
# 5. LOAD EMBEDDING MODEL
# ============================================================

def load_embedding_model():

    print("\nLoading embedding model...")

    model = SentenceTransformer(MODEL_NAME)

    print("Embedding model loaded.")

    return model


# ============================================================
# 6. CREATE QUERY EMBEDDING
# ============================================================

def create_query_embedding(question, model):

    query_embedding = model.encode(
        [question],
        convert_to_numpy=True
    )

    query_embedding = np.asarray(
        query_embedding,
        dtype=np.float32
    )

    faiss.normalize_L2(query_embedding)

    return query_embedding


# ============================================================
# 7. DENSE RETRIEVAL USING FAISS
# ============================================================

def dense_search(question, model, index):

    query_embedding = create_query_embedding(
        question,
        model
    )

    result_count = min(
        DENSE_CANDIDATES,
        index.ntotal
    )

    scores, indices = index.search(
        query_embedding,
        result_count
    )

    results = []

    for rank, (score, position) in enumerate(
        zip(scores[0], indices[0]),
        start=1
    ):

        if position < 0:
            continue

        results.append({
            "position": int(position),
            "dense_rank": rank,
            "similarity_score": float(score)
        })

    return results


# ============================================================
# 8. SPARSE RETRIEVAL USING BM25
# ============================================================

def sparse_search(question, bm25, total_chunks):

    query_tokens = tokenize(question)

    if not query_tokens:
        return []

    scores = bm25.get_scores(query_tokens)

    # Keep only documents with a positive BM25 score.
    # Documents with no keyword match are excluded.

    ranked_positions = sorted(
        [
            position
            for position, score in enumerate(scores)
            if score > 0
        ],
        key=lambda position: float(scores[position]),
        reverse=True
    )

    result_count = min(
        BM25_CANDIDATES,
        len(ranked_positions)
    )

    results = []

    for rank, position in enumerate(
        ranked_positions[:result_count],
        start=1
    ):

        results.append({
            "position": position,
            "bm25_rank": rank,
            "bm25_score": float(scores[position])
        })

    return results


# ============================================================
# 9. RECIPROCAL RANK FUSION
# ============================================================

def reciprocal_rank_fusion(
    dense_results,
    sparse_results,
    chunks,
    top_k=TOP_K
):

    fused_results = {}

    # --------------------------------------------------------
    # Add dense retrieval rankings
    # --------------------------------------------------------

    for result in dense_results:

        position = result["position"]

        fused_results[position] = {
            "position": position,
            "dense_rank": result["dense_rank"],
            "bm25_rank": None,
            "similarity_score": result["similarity_score"],
            "bm25_score": None,
            "rrf_score": (
                1 / (RRF_K + result["dense_rank"])
            )
        }

    # --------------------------------------------------------
    # Add BM25 rankings
    # --------------------------------------------------------

    for result in sparse_results:

        position = result["position"]

        if position not in fused_results:

            fused_results[position] = {
                "position": position,
                "dense_rank": None,
                "bm25_rank": result["bm25_rank"],
                "similarity_score": None,
                "bm25_score": result["bm25_score"],
                "rrf_score": 0.0
            }

        else:

            fused_results[position]["bm25_rank"] = (
                result["bm25_rank"]
            )

            fused_results[position]["bm25_score"] = (
                result["bm25_score"]
            )

        fused_results[position]["rrf_score"] += (
            1 / (RRF_K + result["bm25_rank"])
        )

    # --------------------------------------------------------
    # Sort by combined RRF score
    # --------------------------------------------------------

    ranked_results = sorted(
        fused_results.values(),
        key=lambda result: result["rrf_score"],
        reverse=True
    )

    final_results = []

    for result in ranked_results[:top_k]:

        chunk = chunks[result["position"]]

        final_results.append({
            "chunk_id": chunk["chunk_id"],
            "source_file": chunk["source_file"],
            "section_heading": chunk["section_heading"],
            "content": chunk["content"],
            "dense_rank": result["dense_rank"],
            "bm25_rank": result["bm25_rank"],
            "similarity_score": result["similarity_score"],
            "bm25_score": result["bm25_score"],
            "rrf_score": result["rrf_score"]
        })

    return final_results


# ============================================================
# 10. HYBRID SEARCH
# ============================================================

def hybrid_search(
    question,
    model,
    index,
    bm25,
    chunks
):

    dense_results = dense_search(
        question,
        model,
        index
    )

    sparse_results = sparse_search(
        question,
        bm25,
        len(chunks)
    )

    final_results = reciprocal_rank_fusion(
        dense_results,
        sparse_results,
        chunks
    )

    return final_results


# ============================================================
# 11. DISPLAY RESULTS
# ============================================================

def display_results(question, results):

    print("\n" + "=" * 75)
    print("HYBRID RAG DOCUMENT RETRIEVAL RESULTS")
    print("=" * 75)

    print("\nQuestion:", question)

    if not results:
        print("\nNo matching documents found.")
        return

    for rank, result in enumerate(
        results,
        start=1
    ):

        print(f"\nFINAL RANK: {rank}")

        print(
            "RRF score:",
            f"{result['rrf_score']:.6f}"
        )

        print("Dense rank:", result["dense_rank"])

        print("BM25 rank:", result["bm25_rank"])

        if result["similarity_score"] is not None:
            print(
                "Cosine similarity:",
                f"{result['similarity_score']:.4f}"
            )

        if result["bm25_score"] is not None:
            print(
                "BM25 score:",
                f"{result['bm25_score']:.4f}"
            )

        print("Chunk ID:", result["chunk_id"])

        print("Source:", result["source_file"])

        print("Section:", result["section_heading"])

        print("\nRetrieved content:")
        print(result["content"])

        print("-" * 75)


# ============================================================
# 12. MAIN INTERACTIVE SEARCH
# ============================================================

def main():

    print("=" * 75)
    print("AZURE FRAUD DETECTION - HYBRID RAG RETRIEVAL ENGINE")
    print("=" * 75)

    index, chunks = load_vector_database()

    bm25 = build_bm25_index(chunks)

    model = load_embedding_model()

    print("\nHybrid retrieval engine is ready.")

    print("\nEnter a question about the project.")
    print("Type 'exit' to stop.")

    while True:

        question = input("\nYour question: ").strip()

        if question.lower() in ["exit", "quit"]:
            print("\nExiting hybrid retrieval engine.")
            break

        if not question:
            print("Please enter a question.")
            continue

        results = hybrid_search(
            question,
            model,
            index,
            bm25,
            chunks
        )

        display_results(
            question,
            results
        )


if __name__ == "__main__":
    main()
