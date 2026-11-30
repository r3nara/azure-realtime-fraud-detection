
import json
from pathlib import Path

import faiss
import numpy as np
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


# ============================================================
# 2. LOAD THE FAISS INDEX AND METADATA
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

    # Verify that vectors and metadata have matching positions.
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

    print("FAISS vectors:", index.ntotal)
    print("Metadata records:", len(chunks))
    print("Vector dimensions:", index.d)

    return index, chunks


# ============================================================
# 3. LOAD THE EMBEDDING MODEL
# ============================================================

def load_embedding_model():

    print("\nLoading embedding model...")

    model = SentenceTransformer(MODEL_NAME)

    print("Embedding model loaded.")

    return model


# ============================================================
# 4. CONVERT USER QUESTION INTO AN EMBEDDING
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

    # Normalize the query using the same method
    # used for the document embeddings.
    faiss.normalize_L2(query_embedding)

    return query_embedding


# ============================================================
# 5. SEARCH THE FAISS INDEX
# ============================================================

def search_documents(
    question,
    model,
    index,
    chunks,
    top_k=TOP_K
):

    query_embedding = create_query_embedding(
        question,
        model
    )

    result_count = min(top_k, index.ntotal)

    scores, indices = index.search(
        query_embedding,
        result_count
    )

    results = []

    for score, position in zip(
        scores[0],
        indices[0]
    ):

        if position < 0:
            continue

        chunk = chunks[int(position)]

        results.append({
            "similarity_score": float(score),
            "chunk_id": chunk["chunk_id"],
            "source_file": chunk["source_file"],
            "section_heading": chunk["section_heading"],
            "content": chunk["content"]
        })

    return results


# ============================================================
# 6. DISPLAY SEARCH RESULTS
# ============================================================

def display_results(question, results):

    print("\n" + "=" * 70)
    print("RAG DOCUMENT RETRIEVAL RESULTS")
    print("=" * 70)

    print("\nQuestion:", question)

    if not results:
        print("\nNo matching documents found.")
        return

    for rank, result in enumerate(
        results,
        start=1
    ):

        print(f"\nRANK: {rank}")

        print(
            "Similarity score:",
            f"{result['similarity_score']:.4f}"
        )

        print("Chunk ID:", result["chunk_id"])

        print("Source:", result["source_file"])

        print("Section:", result["section_heading"])

        print("\nRetrieved content:")
        print(result["content"])

        print("-" * 70)


# ============================================================
# 7. MAIN INTERACTIVE SEARCH
# ============================================================

def main():

    print("=" * 70)
    print("AZURE FRAUD DETECTION - RAG RETRIEVAL ENGINE")
    print("=" * 70)

    index, chunks = load_vector_database()

    model = load_embedding_model()

    print("\nRetrieval engine is ready.")

    print("\nEnter a question about the project.")
    print("Type 'exit' to stop.")

    while True:

        question = input("\nYour question: ").strip()

        if question.lower() in ["exit", "quit"]:
            print("\nExiting retrieval engine.")
            break

        if not question:
            print("Please enter a question.")
            continue

        results = search_documents(
            question,
            model,
            index,
            chunks
        )

        display_results(
            question,
            results
        )


if __name__ == "__main__":
    main()
