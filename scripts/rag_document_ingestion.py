
import json
import re
from pathlib import Path

from sentence_transformers import SentenceTransformer


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"

SOURCE_FILES = [
    PROJECT_ROOT / "README.md",
    PROJECT_ROOT / "docs" / "architecture" / "architecture.md",
    PROJECT_ROOT / "docs" / "design-decisions" / "ADR-001-architecture.md",
    PROJECT_ROOT / "src" / "fraud_processor" / "fraud_rules.py",
]

OUTPUT_DIR = PROJECT_ROOT / "data" / "rag"
OUTPUT_FILE = OUTPUT_DIR / "processed_chunks.json"

TARGET_CHUNK_TOKENS = 200
CHUNK_OVERLAP_TOKENS = 30


# ============================================================
# 2. CLEAN MARKDOWN
# ============================================================

def clean_markdown(markdown_text):
    """
    Remove fenced code blocks from initial text ingestion.

    Preserve paragraphs, headings, lists and Markdown tables.
    """

    markdown_text = re.sub(
        r"(?ms)^[ \t]*```.*?^[ \t]*```[ \t]*\n?",
        "",
        markdown_text,
    )

    return markdown_text.strip()


# ============================================================
# 3. EXTRACT MARKDOWN SECTIONS
# ============================================================

def extract_sections(markdown_text):
    """
    Split Markdown using headings while preserving heading hierarchy.
    """

    sections = []
    heading_stack = []
    current_lines = []

    def save_section():

        body = "\n".join(current_lines).strip()

        if not body:
            return

        heading = " > ".join(
            item["text"] for item in heading_stack
        )

        if not heading:
            heading = "Introduction"

        sections.append({
            "section_heading": heading,
            "content": body,
        })

    for line in markdown_text.splitlines():

        match = re.match(
            r"^(#{1,6})\s+(.+?)\s*#*\s*$",
            line,
        )

        if match:

            save_section()
            current_lines.clear()

            level = len(match.group(1))
            heading_text = match.group(2).strip()

            while (
                heading_stack
                and heading_stack[-1]["level"] >= level
            ):
                heading_stack.pop()

            heading_stack.append({
                "level": level,
                "text": heading_text,
            })

        else:
            current_lines.append(line)

    save_section()

    return sections


# ============================================================
# 4. TEXT UNIT CREATION
# ============================================================

def split_paragraph_into_units(paragraph):
    """
    Split a paragraph into sentence-sized units.

    Markdown tables and list items are kept as individual units.
    """

    lines = paragraph.splitlines()

    # Keep Markdown table rows intact.
    if any(line.strip().startswith("|") for line in lines):
        return [
            line.strip()
            for line in lines
            if line.strip()
        ]

    # Keep bullet and numbered list items intact.
    if all(
        re.match(r"^\s*(?:[-*+]|\d+[.)])\s+", line)
        for line in lines
        if line.strip()
    ):
        return [
            line.strip()
            for line in lines
            if line.strip()
        ]

    # Join wrapped paragraph lines before sentence splitting.
    text = " ".join(
        line.strip()
        for line in lines
        if line.strip()
    )

    # Split after sentence-ending punctuation.
    sentences = re.split(
        r'(?<=[.!?])\s+(?=[A-Z0-9“"\'])',
        text,
    )

    return [
        sentence.strip()
        for sentence in sentences
        if sentence.strip()
    ]


def split_content_into_units(content):
    """
    Split section content into paragraphs and then sentences.
    """

    paragraphs = re.split(
        r"\n\s*\n",
        content.strip(),
    )

    units = []

    for paragraph in paragraphs:

        paragraph = paragraph.strip()

        if not paragraph:
            continue

        units.extend(
            split_paragraph_into_units(paragraph)
        )

    return units


# ============================================================
# 5. TOKEN COUNTING AND OVERSIZED UNIT HANDLING
# ============================================================

def get_token_count(text, tokenizer, add_special_tokens=False):

    return len(
        tokenizer.encode(
            text,
            add_special_tokens=add_special_tokens,
        )
    )


def split_oversized_unit(
    text,
    tokenizer,
    content_limit,
):
    """
    Fallback for a single sentence, table row or list item
    that cannot fit inside the available token budget.

    Original text is sliced using tokenizer character offsets.
    """

    encoded = tokenizer(
        text,
        add_special_tokens=False,
        return_offsets_mapping=True,
        truncation=False,
    )

    offsets = encoded["offset_mapping"]

    if not offsets:
        return []

    pieces = []
    start_token = 0

    while start_token < len(offsets):

        end_token = min(
            start_token + content_limit,
            len(offsets),
        )

        char_start = offsets[start_token][0]
        char_end = offsets[end_token - 1][1]

        piece = text[char_start:char_end].strip()

        if piece:
            pieces.append(piece)

        start_token = end_token

    return pieces


# ============================================================
# 6. SENTENCE-AWARE CHUNKING
# ============================================================

def create_chunks(sections, tokenizer, max_sequence_length):
    """
    Create sentence-aware chunks with approximate overlap.

    Complete sentences, list items and table rows are kept together
    whenever they fit within the model's token limit.

    Token offsets are used only when an individual unit is too large.
    """

    chunks = []

    for section in sections:

        heading = section["section_heading"]
        original_content = section["content"]

        heading_token_count = get_token_count(
            heading,
            tokenizer,
        )

        content_limit = min(
            TARGET_CHUNK_TOKENS - heading_token_count - 2,
            max_sequence_length - heading_token_count - 2,
        )

        if content_limit <= 0:
            raise ValueError(
                f"Heading is too long: {heading}"
            )

        units = split_content_into_units(original_content)

        # Split only individual units that exceed the content budget.
        prepared_units = []

        for unit in units:

            unit_token_count = get_token_count(
                unit,
                tokenizer,
            )

            if unit_token_count <= content_limit:
                prepared_units.append(unit)

            else:
                prepared_units.extend(
                    split_oversized_unit(
                        unit,
                        tokenizer,
                        content_limit,
                    )
                )

        current_units = []

        def build_chunk_text(chunk_units):

            return (
                f"{heading}\n\n"
                + "\n\n".join(chunk_units)
            )

        def save_current_chunk():

            if not current_units:
                return

            chunk_text = build_chunk_text(current_units)

            final_token_count = get_token_count(
                chunk_text,
                tokenizer,
                add_special_tokens=True,
            )

            if final_token_count > max_sequence_length:
                raise ValueError(
                    f"Chunk exceeds model limit: "
                    f"{final_token_count} tokens. "
                    f"Section: {heading}"
                )

            chunks.append({
                "section_heading": heading,
                "content": chunk_text,
                "token_count": final_token_count,
            })

        for unit in prepared_units:

            candidate_units = current_units + [unit]
            candidate_text = build_chunk_text(candidate_units)

            candidate_token_count = get_token_count(
                candidate_text,
                tokenizer,
                add_special_tokens=True,
            )

            if candidate_token_count <= min(
                TARGET_CHUNK_TOKENS,
                max_sequence_length,
            ):
                current_units.append(unit)
                continue

            # Save the current chunk before starting another.
            save_current_chunk()

            # Retain complete trailing units for approximate overlap.
            overlap_units = []

            for previous_unit in reversed(current_units):

                trial_overlap = (
                    [previous_unit] + overlap_units
                )

                trial_text = build_chunk_text(trial_overlap)

                overlap_count = get_token_count(
                    trial_text,
                    tokenizer,
                    add_special_tokens=True,
                )

                # Do not exceed the approximate overlap target.
                if (
                    overlap_count
                    <= heading_token_count
                    + CHUNK_OVERLAP_TOKENS
                    + 2
                ):
                    overlap_units = trial_overlap
                else:
                    break

            current_units = overlap_units

            # Add the next unit to the new chunk.
            current_units.append(unit)

            # A single unit should already fit because oversized
            # units were split earlier.
            check_text = build_chunk_text(current_units)

            if get_token_count(
                check_text,
                tokenizer,
                add_special_tokens=True,
            ) > max_sequence_length:

                raise ValueError(
                    f"Unable to fit unit within model limit. "
                    f"Section: {heading}"
                )

        save_current_chunk()

    return chunks


# ============================================================
# 7. SIMPLE PYTHON SOURCE CHUNKING
# ============================================================

def create_python_chunks(source_text, source_label, tokenizer, max_sequence_length):
    """
    Split Python source by complete lines, preserving original indentation.

    This deliberately avoids AST parsing and complicated rule extraction.
    A small line overlap helps retrieval when a rule spans chunk boundaries.
    """

    lines = source_text.splitlines()
    chunks = []
    max_tokens = min(TARGET_CHUNK_TOKENS, max_sequence_length)
    overlap_lines = 5

    def make_content(start_line, end_line, chunk_number):
        code = "\n".join(lines[start_line:end_line]).rstrip()
        heading = (
            f"{source_label} > Python source "
            f"(lines {start_line + 1}-{end_line})"
        )
        content = (
            f"{heading}\n\n"
            f"Source file: {source_label}\n"
            f"Python source lines {start_line + 1}-{end_line}:\n"
            f"```python\n{code}\n```"
        )
        return heading, content

    start = 0
    while start < len(lines):
        end = start
        best_end = start

        while end < len(lines):
            candidate_heading, candidate_content = make_content(
                start, end + 1, len(chunks) + 1
            )
            token_count = get_token_count(
                candidate_content,
                tokenizer,
                add_special_tokens=True,
            )

            if token_count > max_tokens:
                break

            best_end = end + 1
            end += 1

        if best_end == start:
            # A single exceptionally long source line: retain it as a chunk
            # if it fits the model limit; otherwise fail clearly.
            heading, content = make_content(start, start + 1, len(chunks) + 1)
            token_count = get_token_count(
                content, tokenizer, add_special_tokens=True
            )
            if token_count > max_sequence_length:
                raise ValueError(
                    f"One source line exceeds the model limit in "
                    f"{source_label}, line {start + 1}."
                )
            best_end = start + 1

        heading, content = make_content(start, best_end, len(chunks) + 1)
        token_count = get_token_count(
            content,
            tokenizer,
            add_special_tokens=True,
        )

        chunks.append({
            "section_heading": heading,
            "content": content,
            "token_count": token_count,
        })

        if best_end >= len(lines):
            break

        # Start the next chunk with a small overlap, but always advance.
        start = max(start + 1, best_end - overlap_lines)

    return chunks


# ============================================================
# 7. PROCESS SOURCE DOCUMENTS
# ============================================================

def process_documents(model):

    all_chunks = []

    tokenizer = model.tokenizer
    max_sequence_length = model.max_seq_length

    # We tokenize complete sections for offset calculation.
    tokenizer.model_max_length = 10**9

    print(
        "\nModel maximum sequence length:",
        max_sequence_length,
    )

    for source_file in SOURCE_FILES:

        if not source_file.exists():

            print(
                f"\nWARNING: File not found: {source_file}"
            )

            continue

        print(f"\nReading: {source_file.name}")

        source_text = source_file.read_text(encoding="utf-8")

        if source_file.suffix.lower() == ".py":
            print("Processing Python source using line-based chunking.")
            document_chunks = create_python_chunks(
                source_text,
                source_file.relative_to(PROJECT_ROOT).as_posix(),
                tokenizer,
                max_sequence_length,
            )
        else:
            markdown_text = clean_markdown(source_text)
            sections = extract_sections(markdown_text)

            print("Sections extracted:", len(sections))

            document_chunks = create_chunks(
                sections,
                tokenizer,
                max_sequence_length,
            )

        relative_path = source_file.relative_to(
            PROJECT_ROOT
        ).as_posix()

        for chunk_number, chunk in enumerate(
            document_chunks,
            start=1,
        ):

            all_chunks.append({
                "chunk_id": (
                    f"{source_file.stem}_{chunk_number:04d}"
                ),
                "source_file": relative_path,
                "section_heading": chunk["section_heading"],
                "content": chunk["content"],
                "token_count": chunk["token_count"],
            })

        print(
            "Chunks generated:",
            len(document_chunks),
        )

    return all_chunks


# ============================================================
# 8. SAVE JSON OUTPUT
# ============================================================

def save_chunks(chunks):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    with OUTPUT_FILE.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            chunks,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print("\nOutput saved to:")
    print(OUTPUT_FILE)


# ============================================================
# 9. MAIN EXECUTION
# ============================================================

def main():

    print("=" * 60)
    print("RAG DOCUMENT INGESTION")
    print("=" * 60)

    print("\nLoading embedding model...")

    model = SentenceTransformer(MODEL_NAME)

    print("Embedding model loaded successfully.")

    chunks = process_documents(model)

    if not chunks:
        raise RuntimeError(
            "No document chunks were generated."
        )

    save_chunks(chunks)

    print("\n" + "=" * 60)
    print("INGESTION SUMMARY")
    print("=" * 60)

    print("Total chunks:", len(chunks))

    token_counts = [
        chunk["token_count"] for chunk in chunks
    ]

    print("Largest chunk:", max(token_counts), "tokens")
    print("Smallest chunk:", min(token_counts), "tokens")

    print("\nSource distribution:")

    source_counts = {}

    for chunk in chunks:

        source = chunk["source_file"]

        source_counts[source] = (
            source_counts.get(source, 0) + 1
        )

    for source, count in source_counts.items():

        print(f"{source}: {count} chunks")

    print("\nDocument ingestion completed successfully.")


if __name__ == "__main__":
    main()
