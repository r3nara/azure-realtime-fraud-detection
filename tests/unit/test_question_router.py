
import pytest

from scripts.question_router import QuestionRouter


@pytest.fixture
def router():
    return QuestionRouter()


@pytest.mark.parametrize(
    "question, expected_route",
    [
        (
            "Explain F03_LOCATION_CHANGE.",
            "KNOWLEDGE"
        ),
        (
            "What is an Event Hub consumer group?",
            "KNOWLEDGE"
        ),
        (
            "Describe the architecture of this project.",
            "KNOWLEDGE"
        ),
        (
            "What happens to transactions that fail validation?",
            "KNOWLEDGE"
        ),
        (
            "How many transactions were flagged?",
            "DATA"
        ),
        (
            "Which fraud rule triggered most frequently?",
            "DATA"
        ),
        (
            "How many HIGH-risk customers do we have?",
            "DATA"
        ),
        (
            "Which rule triggered most frequently, and explain why?",
            "COMBINED"
        ),
        (
            "Why are there 7 flagged transactions?",
            "COMBINED"
        ),
    ]
)
def test_question_routing(router, question, expected_route):

    result = router.route(question)

    assert result["route"] == expected_route
    assert result["reason"]


@pytest.mark.parametrize(
    "question",
    [
        "",
        "   ",
        None,
        123
    ]
)
def test_invalid_questions_raise_error(router, question):

    with pytest.raises(ValueError):
        router.route(question)
