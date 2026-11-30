
import contextlib
import io
import re
import sys
from pathlib import Path

import streamlit as st


# --------------------------------------------------
# Import existing assistant modules
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent
SCRIPTS_DIR = PROJECT_ROOT / "scripts"

sys.path.insert(0, str(SCRIPTS_DIR))

import rag_answer as assistant


# --------------------------------------------------
# Page configuration
# --------------------------------------------------

st.set_page_config(
    page_title="Fraud Detection Platform | AI Assistant",
    page_icon="🔍",
    layout="wide"
)

st.title("AI Fraud Analytics Assistant")

st.caption(
    "An intelligent analytics assistant within the "
    "Real-Time Fraud Detection Platform. "
    "Ask questions about fraud detection, transaction "
    "analytics and project architecture."
)


# --------------------------------------------------
# Initialize assistant once per Streamlit session
# --------------------------------------------------

@st.cache_resource(show_spinner=False)
def load_assistant():
    return assistant.initialize_assistant()


# --------------------------------------------------
# Extract generated answer from existing CLI output
# --------------------------------------------------

def extract_answer(output):

    match = re.search(
        r"GENERATED ANSWER:\s*\n(.*?)\n-+\nSOURCE REFERENCES:",
        output,
        re.DOTALL
    )

    if match:
        return match.group(1).strip()

    return output.strip()


# --------------------------------------------------
# Process question using existing assistant functions
# --------------------------------------------------

def process_question(question, components):

    index, chunks, bm25, model, router, gold = components

    route_result = router.route(question)
    route = route_result["route"]

    captured_output = io.StringIO()

    with contextlib.redirect_stdout(captured_output):

        if route == "KNOWLEDGE":

            assistant.process_knowledge_question(
                question,
                index,
                chunks,
                bm25,
                model
            )

        elif route == "DATA":

            assistant.process_data_question(
                question,
                gold
            )

        elif route == "COMBINED":

            assistant.process_combined_question(
                question,
                index,
                chunks,
                bm25,
                model,
                gold
            )

    full_output = captured_output.getvalue()

    answer = extract_answer(full_output)

    return {
        "answer": answer,
        "route": route,
        "reason": route_result["reason"],
        "references": full_output
    }


# --------------------------------------------------
# Display previous conversation
# --------------------------------------------------

if "messages" not in st.session_state:
    st.session_state.messages = []


for message in st.session_state.messages:

    with st.chat_message(message["role"]):

        if message["role"] == "assistant":

            st.caption(
                f"Question route: {message['route']}"
            )

        st.markdown(message["content"])

        if message["role"] == "assistant":

            with st.expander("View source references and details"):
                st.text(message["references"])


# --------------------------------------------------
# Initialize and load assistant
# --------------------------------------------------

try:

    with st.spinner(
        "Initializing AI assistant, loading FAISS and embedding model..."
    ):

        components = load_assistant()

    st.sidebar.success("AI assistant is ready")

    st.sidebar.markdown("### Available capabilities")
    st.sidebar.markdown(
        """
        - **Knowledge:** Project documentation and code
        - **Data:** Gold analytical metrics
        - **Combined:** Analytics with technical explanations
        """
    )

except Exception as error:

    st.error(f"Assistant initialization failed: {error}")
    st.info(
        "Check that Ollama is running and the RAG index "
        "and Gold CSV files are available."
    )

    st.stop()


# --------------------------------------------------
# Chat input
# --------------------------------------------------

question = st.chat_input(
    "Ask a question about fraud analytics..."
)

if question:

    st.session_state.messages.append({
        "role": "user",
        "content": question
    })

    with st.chat_message("user"):
        st.markdown(question)

    with st.chat_message("assistant"):

        try:

            with st.spinner("Analyzing your question..."):

                result = process_question(
                    question,
                    components
                )

            st.caption(
                f"Question route: {result['route']}"
            )

            st.markdown(result["answer"])

            with st.expander("View source references and details"):
                st.text(result["references"])

            st.session_state.messages.append({
                "role": "assistant",
                "content": result["answer"],
                "route": result["route"],
                "reason": result["reason"],
                "references": result["references"]
            })

        except Exception as error:

            error_message = (
                f"An error occurred while processing your question: {error}"
            )

            st.error(error_message)

            st.session_state.messages.append({
                "role": "assistant",
                "content": error_message,
                "route": "ERROR",
                "reason": "",
                "references": ""
            })


# --------------------------------------------------
# Sidebar controls
# --------------------------------------------------

if st.sidebar.button("Clear conversation"):

    st.session_state.messages = []
    st.rerun()

st.sidebar.divider()

st.sidebar.caption(
    "Powered by Qwen 2.5 3B, FAISS, BM25 "
    "and Gold analytical data."
)
