"""Provider finish handling and persisted bounded retry diagnostics."""

from types import SimpleNamespace

import pytest

from equiprag_system2.common.state import State
from equiprag_system2.pipelines.llm_enrichment.chat_context import work_claim
from equiprag_system2.pipelines.llm_enrichment.ledger import Ledger
from equiprag_system2.pipelines.llm_enrichment.providers import DatabricksProvider, ProviderError


def provider(reason, refusal=None):
    result = SimpleNamespace(
        choices=[
            SimpleNamespace(
                finish_reason=reason,
                message=SimpleNamespace(refusal=refusal, content='{"partial":'),
            )
        ],
        usage=SimpleNamespace(model_dump=lambda: {"completion_tokens": 3000, "secret": "body"}),
        id="request-123",
    )
    client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=lambda **_: result))
    )
    return DatabricksProvider(
        endpoint="https://test.cloud.databricks.com/ai-gateway/mlflow/v1",
        deployment="test",
        schema={},
        prompt="test",
        taxonomy={},
        max_output_tokens=3000,
        client=client,
    )


@pytest.mark.parametrize(
    "reason,refusal,retry,category",
    [
        ("length", None, True, "INCOMPLETE_RESPONSE"),
        ("content_filter", None, False, "REFUSED"),
        ("stop", "secret refusal body", False, "REFUSED"),
        ("tool_calls", None, False, "INCOMPLETE_RESPONSE"),
        ("unknown secret", None, False, "INCOMPLETE_RESPONSE"),
    ],
)
def test_finish_reason_diagnostics(reason, refusal, retry, category):
    with pytest.raises(ProviderError) as caught:
        provider(reason, refusal).generate({"messages": []})
    error = caught.value
    assert error.retryable is retry
    assert error.category == category
    assert error.diagnostics["usage"] == {"completion_tokens": 3000}
    assert error.diagnostics["provider_request_id"] == "request-123"
    assert "secret" not in str(error.diagnostics)
    assert "partial" not in str(error.diagnostics)


def test_truncation_is_bounded_and_diagnostics_persist(tmp_path):
    state = State(tmp_path / "failures.sqlite")
    ledger = Ledger(state)
    interaction = {
        "interaction_id": "i",
        "source_content_hash": "h",
        "messages": [],
        "current_message_ids": [],
        "context_message_ids": [],
    }
    ledger.reconcile([interaction], {"policy": "v5"})
    for attempt, expected in [(1, "RETRYABLE_FAILED"), (2, "PERMANENT_FAILED")]:
        claim = ledger.claim(2, 180)
        assert work_claim(ledger, claim, provider("length"), max_attempts=2) == expected
        record = state.read("provider_failure:" + claim["key"] + ":" + str(attempt))
        assert record["finish_reason"] == "length"
        assert record["attempt"] == attempt
        state.db.execute("UPDATE requests SET next_attempt=0")
        state.db.commit()
    assert ledger.claim(2, 180) is None
    state.close()
