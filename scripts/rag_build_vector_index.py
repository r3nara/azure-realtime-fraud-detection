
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

INPUT_FILE = PROJECT_ROOT / "data" / "rag" / "processed_chunks.json"

OUTPUT_DIR = PROJECT_ROOT / "data" / "rag"

INDEX_FILE = OUTPUT_DIR / "faiss.index"
METADATA_FILE = OUTPUT_DIR / "vector_metadata.json"


# ============================================================
# 2. LOAD DOCUMENT CHUNKS
# ============================================================

def load_chunks():

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Chunk file not found: {INPUT_FILE}"
        )

    with INPUT_FILE.open("r", encoding="utf-8") as file:
        chunks = json.load(file)

    if not chunks:
        raise ValueError("No document chunks found.")

    print("Chunks loaded:", len(chunks))

    return chunks


# ============================================================
# 3. GENERATE EMBEDDINGS
# ============================================================

def generate_embeddings(chunks, model):

    texts = [
        chunk["content"]
        for chunk in chunks
    ]

    print("\nGenerating embeddings...")

    embeddings = model.encode(
        texts,
        batch_size=16,
        show_progress_bar=True,
        convert_to_numpy=True
    )

    embeddings = np.asarray(
        embeddings,
        dtype=np.float32
    )

    print("Embedding matrix shape:", embeddings.shape)

    return embeddings


# ============================================================
# 4. NORMALIZE VECTORS
# ============================================================

def normalize_embeddings(embeddings):

    print("\nNormalizing embeddings...")

    faiss.normalize_L2(embeddings)

    norms = np.linalg.norm(
        embeddings,
        axis=1
    )

    print("Minimum vector norm:", round(float(norms.min()), 6))
    print("Maximum vector norm:", round(float(norms.max()), 6))

    return embeddings


# ============================================================
# 5. BUILD FAISS INDEX
# ============================================================

def build_faiss_index(embeddings):

    dimension = embeddings.shape[1]

    print("\nCreating FAISS index...")

    # Inner product on normalized vectors is equivalent
    # to cosine similarity.
    index = faiss.IndexFlatIP(dimension)

    index.add(embeddings)

    print("FAISS index created.")
    print("Vector dimensions:", dimension)
    print("Vectors indexed:", index.ntotal)

    return index


# ============================================================
# 6. SAVE INDEX AND METADATA
# ============================================================

def save_index(index, chunks):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    faiss.write_index(
        index,
        str(INDEX_FILE)
    )

    metadata = {
        "model_name": MODEL_NAME,
        "vector_dimension": index.d,
        "similarity_metric": "cosine_similarity",
        "total_vectors": index.ntotal,
        "chunks": chunks
    }

    with METADATA_FILE.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            metadata,
            file,
            indent=4,
            ensure_ascii=False
        )

    print("\nIndex saved to:")
    print(INDEX_FILE)

    print("\nMetadata saved to:")
    print(METADATA_FILE)


# ============================================================
# 7. VERIFY SAVED INDEX
# ============================================================

def verify_index():

    loaded_index = faiss.read_index(
        str(INDEX_FILE)
    )

    with METADATA_FILE.open(
        "r",
        encoding="utf-8"
    ) as file:

        metadata = json.load(file)

    print("\n========== INDEX VERIFICATION ==========")

    print("Vectors in FAISS:", loaded_index.ntotal)

    print(
        "Vectors in metadata:",
        len(metadata["chunks"])
    )

    print(
        "Vector dimension:",
        loaded_index.d
    )

    if loaded_index.ntotal != len(metadata["chunks"]):
        raise RuntimeError(
            "FAISS index and metadata counts do not match."
        )

    if loaded_index.d != metadata["vector_dimension"]:
        raise RuntimeError(
            "FAISS index and metadata dimensions do not match."
        )

    print("Index verification successful.")


# ============================================================
# 8. MAIN
# ============================================================

def main():

    print("=" * 60)
    print("RAG EMBEDDING GENERATION AND FAISS INDEX")
    print("=" * 60)

    chunks = load_chunks()

    print("\nLoading embedding model...")

    model = SentenceTransformer(MODEL_NAME)

    embeddings = generate_embeddings(
        chunks,
        model
    )

    embeddings = normalize_embeddings(
        embeddings
    )

    index = build_faiss_index(
        embeddings
    )

    save_index(
        index,
        chunks
    )

    verify_index()

    print("\nVector index creation completed successfully.")


if __name__ == "__main__":
    main()
