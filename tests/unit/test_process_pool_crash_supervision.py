from unittest.mock import MagicMock, patch
from concurrent.futures import Future
from concurrent.futures.process import BrokenProcessPool

from cdisc_rules_engine.enums.execution_status import ExecutionStatus
from cdisc_rules_engine.models.rule_validation_result import RuleValidationResult
from cdisc_rules_engine.models.validation_args import Validation_args
from scripts.run_validation import _execute_rules_in_process_pool


def dummy_init():
    pass


def test_rule_validation_result_from_execution_error():
    rule_dict = {
        "core_id": "CORE-000123",
        "executability": "Fully Executable",
        "actions": [{"params": {"message": "Test action message"}}],
    }
    result = RuleValidationResult.from_execution_error(rule_dict, "Process crashed")
    assert result.id == "CORE-000123"
    assert result.execution_status == ExecutionStatus.EXECUTION_ERROR.value
    assert result.message == "Test action message"
    assert len(result.results) == 1
    assert result.results[0]["executionStatus"] == ExecutionStatus.EXECUTION_ERROR.value


def test_rule_validation_result_from_execution_error_string_rule():
    result = RuleValidationResult.from_execution_error("CORE-999999", "Crash details")
    assert result.id == "CORE-999999"
    assert result.execution_status == ExecutionStatus.EXECUTION_ERROR.value
    assert result.message == "Crash details"


def test_process_pool_broken_pool_does_not_hang():
    """
    Verifies that when a worker process crashes causing a BrokenProcessPool,
    _execute_rules_in_process_pool catches it, does not hang, and records
    ExecutionStatus.EXECUTION_ERROR for the affected rules.
    """
    rules = [
        {"core_id": "CORE-001"},
        {"core_id": "CORE-002"},
        {"core_id": "CORE-003"},
    ]
    mock_args = MagicMock(spec=Validation_args)
    mock_args.pool_size = 2

    fut1 = Future()
    fut1.set_result(RuleValidationResult.from_skipped_rule("CORE-001", "Success"))

    fut2 = Future()
    fut2.set_exception(
        BrokenProcessPool("A process in the process pool was terminated abruptly")
    )

    fut3 = Future()
    fut3.set_exception(
        BrokenProcessPool("A process in the process pool was terminated abruptly")
    )

    mock_executor = MagicMock()
    mock_executor.submit.side_effect = [fut1, fut2, fut3]

    with patch(
        "scripts.run_validation.ProcessPoolExecutor",
        return_value=mock_executor,
    ):
        results = list(
            _execute_rules_in_process_pool(
                rules=rules,
                shared_cache=MagicMock(),
                datasets=[],
                args=mock_args,
                library_metadata=MagicMock(),
                initializer=dummy_init,
            )
        )

    assert len(results) == 3
    statuses = {r.id: r.execution_status for r in results}
    assert statuses["CORE-001"] == ExecutionStatus.SKIPPED.value
    assert statuses["CORE-002"] == ExecutionStatus.EXECUTION_ERROR.value
    assert statuses["CORE-003"] == ExecutionStatus.EXECUTION_ERROR.value
    mock_executor.shutdown.assert_called_once_with(wait=False, cancel_futures=True)


def test_process_pool_unexpected_exception():
    """
    Verifies that if a worker raises an unexpected exception,
    the rule validation result records EXECUTION_ERROR.
    """
    rules = [{"core_id": "CORE-ERR-001"}]
    mock_args = MagicMock(spec=Validation_args)
    mock_args.pool_size = 1

    fut = Future()
    fut.set_exception(RuntimeError("Unexpected synthetic failure"))

    mock_executor = MagicMock()
    mock_executor.submit.return_value = fut

    with patch(
        "scripts.run_validation.ProcessPoolExecutor",
        return_value=mock_executor,
    ):
        results = list(
            _execute_rules_in_process_pool(
                rules=rules,
                shared_cache=MagicMock(),
                datasets=[],
                args=mock_args,
                library_metadata=MagicMock(),
                initializer=dummy_init,
            )
        )

    assert len(results) == 1
    assert results[0].execution_status == ExecutionStatus.EXECUTION_ERROR.value
    assert "Unexpected synthetic failure" in str(results[0].results)
    mock_executor.shutdown.assert_called_once_with(wait=False, cancel_futures=True)
