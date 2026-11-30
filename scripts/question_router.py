
import re


class QuestionRouter:
    """
    Rule-based router for the AI Fraud Analytics Assistant.

    Routes:
        KNOWLEDGE - Project documentation RAG
        DATA      - Gold analytical data
        COMBINED  - Both RAG and Gold data
    """

    DATA_PATTERNS = [
        r"\bhow many\b",
        r"\bhow much\b",
        r"\bcount\b",
        r"\btotal\b",
        r"\baverage\b",
        r"\bmaximum\b",
        r"\bminimum\b",
        r"\bhighest\b",
        r"\blowest\b",
        r"\bmost frequent\b",
        r"\bmost frequently\b",
        r"\btop\b",
        r"\brank\b",
        r"\bdistribution\b",
        r"\btrend\b",
        r"\bmetrics?\b",
        r"\bstatistics?\b",
        r"\bflagged transactions\b",
        r"\bhigh-risk customers\b",
        r"\bhigh risk customers\b",
        r"\bhigh-risk transactions\b",
        r"\bhigh risk transactions\b",
        r"\bfraud rules? triggered\b",
        r"\btransactions? processed\b",
        r"\btransaction volume\b",
        r"\btransaction amount\b",
    ]

    KNOWLEDGE_PATTERNS = [
        r"\bexplain\b",
        r"\bwhat is\b",
        r"\bwhat are\b",
        r"\bhow does\b",
        r"\bhow do\b",
        r"\bwhy does\b",
        r"\bwhy do\b",
        r"\bwhy is\b",
        r"\bwhy are\b",
        r"\bdescribe\b",
        r"\barchitecture\b",
        r"\bdesign\b",
        r"\bpurpose\b",
        r"\bmeaning\b",
        r"\bdefine\b",
        r"\bevent hub\b",
        r"\bpartitioning\b",
        r"\bconsumer group\b",
        r"\bdata lake\b",
        r"\bdelta lake\b",
        r"\bvalidation\b",
        r"\bquarantine\b",
        r"\bwhat caused\b",
    ]

    def __init__(self):

        self.data_regex = re.compile(
            "|".join(self.DATA_PATTERNS),
            re.IGNORECASE
        )

        self.knowledge_regex = re.compile(
            "|".join(self.KNOWLEDGE_PATTERNS),
            re.IGNORECASE
        )

    def route(self, question):
        """
        Classify a user question.

        Returns:
            Dictionary containing route and reason.
        """

        if not isinstance(question, str) or not question.strip():
            raise ValueError(
                "Question must be a non-empty string."
            )

        normalized_question = question.strip()

        has_data_intent = bool(
            self.data_regex.search(normalized_question)
        )

        has_knowledge_intent = bool(
            self.knowledge_regex.search(normalized_question)
        )

        if has_data_intent and has_knowledge_intent:
            return {
                "route": "COMBINED",
                "reason": (
                    "The question requests both analytical "
                    "data and an explanation."
                )
            }

        if has_data_intent:
            return {
                "route": "DATA",
                "reason": (
                    "The question requests an analytical "
                    "metric or result."
                )
            }

        if has_knowledge_intent:
            return {
                "route": "KNOWLEDGE",
                "reason": (
                    "The question requests conceptual or "
                    "project documentation information."
                )
            }

        return {
            "route": "KNOWLEDGE",
            "reason": (
                "No analytical intent was detected; using "
                "documentation search as the default."
            )
        }


def main():

    router = QuestionRouter()

    test_questions = [
        "Explain F03_LOCATION_CHANGE.",
        "How many transactions were flagged?",
        "Which fraud rule triggered most frequently?",
        "Which fraud rule triggered most frequently, and explain why?",
        "How many HIGH-risk customers do we have?",
        "What is an Event Hub consumer group?",
        "Describe the architecture of this project.",
        "What happens to transactions that fail validation?",
        "Why are there 7 flagged transactions?",
    ]

    print("\n========== QUESTION ROUTER TEST ==========")

    for question in test_questions:

        result = router.route(question)

        print(f"\nQuestion: {question}")
        print(f"Route:    {result['route']}")
        print(f"Reason:   {result['reason']}")


if __name__ == "__main__":
    main()
