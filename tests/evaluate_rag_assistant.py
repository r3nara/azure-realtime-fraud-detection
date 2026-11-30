
import contextlib
import io
import re
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"

sys.path.insert(0, str(SCRIPTS_DIR))

import rag_answer as assistant


# --------------------------------------------------
# Evaluation benchmark
# --------------------------------------------------

TEST_CASES = [
    {
        "question": "Explain F03_LOCATION_CHANGE",
        "route": "KNOWLEDGE",
        "expected": ["F03_LOCATION_CHANGE", "location"],
        "source": "PROJECT DOCUMENTATION SOURCES",
    },
    {
        "question": "What is an Event Hub consumer group?",
        "route": "KNOWLEDGE",
        "expected": ["consumer group"],
        "source": "PROJECT DOCUMENTATION SOURCES",
    },
    {
        "question": "Describe the architecture of this project",
        "route": "KNOWLEDGE",
        "expected": ["architecture"],
        "source": "PROJECT DOCUMENTATION SOURCES",
    },
    {
        "question": "What happens to transactions that fail validation?",
        "route": "KNOWLEDGE",
        "expected": ["validation"],
        "source": "PROJECT DOCUMENTATION SOURCES",
    },
    {
        "question": "How many transactions were flagged?",
        "route": "DATA",
        "expected": ["7"],
        "source": "GOLD ANALYTICAL SOURCES",
    },
    {
        "question": "How many transactions were scored?",
        "route": "DATA",
        "expected": ["167"],
        "source": "GOLD ANALYTICAL SOURCES",
    },
    {
        "question": "Which fraud rule triggered most frequently?",
        "route": "DATA",
        "expected": ["F03_LOCATION_CHANGE", "5"],
        "source": "GOLD ANALYTICAL SOURCES",
    },
    {
        "question": (
            "Which fraud rule triggered most frequently, "
            "and explain how it works?"
        ),
        "route": "COMBINED",
        "expected": ["F03_LOCATION_CHANGE", "5", "location"],
        "source": "GOLD ANALYTICAL SOURCES",
    },
    {
        "question": "Why are there 7 flagged transactions?",
        "route": "COMBINED",
        "expected": ["7", "flagged"],
        "source": "GOLD ANALYTICAL SOURCES",
    },
    {
        "question": "What is the name of the bank connected to this project?",
        "route": "KNOWLEDGE",
        "expected": [],
        "source": "PROJECT DOCUMENTATION SOURCES",
        "must_abstain": True,
    },
]


# --------------------------------------------------
# Extract answer from existing CLI output
# --------------------------------------------------

def extract_answer(output):

    match = re.search(
        r"GENERATED ANSWER:\s*\n(.*?)\n-+\nSOURCE REFERENCES:",
        output,
        re.DOTALL,
    )

    if match:
        return match.group(1).strip()

    return ""


# --------------------------------------------------
# Run one evaluation question
# --------------------------------------------------

def evaluate_question(question, components):

    index, chunks, bm25, model, router, gold = components

    route_result = router.route(question)
    route = route_result["route"]

    captured = io.StringIO()
    start_time = time.perf_counter()

    with contextlib.redirect_stdout(captured):

        if route == "KNOWLEDGE":
            assistant.process_knowledge_question(
                question, index, chunks, bm25, model
            )

        elif route == "DATA":
            assistant.process_data_question(
                question, gold
            )

        elif route == "COMBINED":
            assistant.process_combined_question(
                question, index, chunks, bm25, model, gold
            )

    elapsed = time.perf_counter() - start_time
    output = captured.getvalue()
    answer = extract_answer(output)

    return {
        "route": route,
        "answer": answer,
        "output": output,
        "elapsed": elapsed,
    }


# --------------------------------------------------
# Check expected facts and source references
# --------------------------------------------------

def check_result(case, result):

    answer = result["answer"].lower()
    output = result["output"]
    checks = []

    route_ok = result["route"] == case["route"]
    checks.append(("Route", route_ok))

    if case.get("must_abstain", False):

        abstention_phrases = [
            "not specified",
            "not mentioned",
            "does not mention",
            "no bank",
            "cannot determine",
            "not provided",
            "not available",
        ]

        abstained = any(
            phrase in answer
            for phrase in abstention_phrases
        )

        checks.append(("Abstention", abstained))

    else:

        facts_ok = all(
            fact.lower() in answer
            for fact in case["expected"]
        )

        checks.append(("Expected facts", facts_ok))

    source_ok = case["source"] in output
    checks.append(("Source references", source_ok))

    passed = all(value for _, value in checks)

    return passed, checks


# --------------------------------------------------
# Main evaluation
# --------------------------------------------------

def main():

    print("=" * 70)
    print("AI FRAUD ANALYTICS ASSISTANT - EVALUATION")
    print("=" * 70)

    print("\nInitializing assistant...")

    components = assistant.initialize_assistant()

    print("\nRunning benchmark questions...\n")

    results = []

    for number, case in enumerate(TEST_CASES, start=1):

        print("-" * 70)
        print(f"TEST {number}/{len(TEST_CASES)}")
        print("Question:", case["question"])

        try:

            result = evaluate_question(
                case["question"],
                components
            )

            passed, checks = check_result(case, result)

            status = "PASS" if passed else "REVIEW"

            print("Route:", result["route"])
            print("Time:", f"{result['elapsed']:.2f} seconds")
            print("Answer:", result["answer"])

            print("\nChecks:")

            for check_name, check_passed in checks:
                print(
                    f"  {'PASS' if check_passed else 'FAIL'} "
                    f"- {check_name}"
                )

            print("\nResult:", status)

            results.append({
                "question": case["question"],
                "status": status,
                "elapsed": result["elapsed"],
            })

        except Exception as error:

            print("Result: ERROR")
            print("Error:", error)

            results.append({
                "question": case["question"],
                "status": "ERROR",
                "elapsed": 0,
            })

    # --------------------------------------------------
    # Summary
    # --------------------------------------------------

    passed = sum(r["status"] == "PASS" for r in results)
    reviewed = sum(r["status"] == "REVIEW" for r in results)
    errors = sum(r["status"] == "ERROR" for r in results)

    total_time = sum(r["elapsed"] for r in results)

    print("\n")
    print("=" * 70)
    print("EVALUATION SUMMARY")
    print("=" * 70)

    print("Total questions:", len(results))
    print("Passed:", passed)
    print("Need review:", reviewed)
    print("Errors:", errors)
    print("Total execution time:", f"{total_time:.2f} seconds")

    if results:
        print(
            "Average response time:",
            f"{total_time / len(results):.2f} seconds"
        )

    print("=" * 70)


if __name__ == "__main__":
    main()
