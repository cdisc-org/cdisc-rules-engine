import pytest

from cdisc_rules_engine.rules_engine import RulesEngine
from cdisc_rules_engine.enums.execution_status import ExecutionStatus
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, patch

from cdisc_rules_engine.enums.sensitivity import Sensitivity

SUCCESS = ExecutionStatus.SUCCESS.value
ISSUE = ExecutionStatus.ISSUE_REPORTED.value
ERROR = ExecutionStatus.EXECUTION_ERROR.value
SKIPPED = ExecutionStatus.SKIPPED.value


@pytest.fixture
def engine():
    return RulesEngine.__new__(RulesEngine)


def make_result(status, dataset="STUDY", errors=None):
    return {
        "executionStatus": status,
        "dataset": dataset,
        "domain": "N/A" if dataset == "STUDY" else dataset,
        "variables": [],
        "message": None,
        "errors": errors if errors is not None else [],
    }


def make_error(value, dataset="STUDY", row=""):
    return {
        "value": value,
        "dataset": dataset,
        "row": row,
    }


# ---------------------------------------------------------
# 1. Execution status precedence
# ---------------------------------------------------------


@pytest.mark.parametrize(
    "first_status, second_status, expected_status",
    [
        (SUCCESS, ISSUE, ISSUE),
        (ISSUE, SUCCESS, ISSUE),
        (SUCCESS, ERROR, ERROR),
        (ERROR, SUCCESS, ERROR),
        (ISSUE, ERROR, ERROR),
        (ERROR, ISSUE, ERROR),
        (SKIPPED, ISSUE, ISSUE),
        (ISSUE, SKIPPED, ISSUE),
        (SKIPPED, SUCCESS, SUCCESS),
        (SUCCESS, SKIPPED, SUCCESS),
        (SKIPPED, SKIPPED, SKIPPED),
    ],
)
def test_study_status_precedence(engine, first_status, second_status, expected_status):
    results = {
        "AE": [make_result(first_status, "AE")],
        "XO": [make_result(second_status, "XO")],
    }

    collapsed = engine._collapse_to_study_result(results)

    assert list(collapsed) == ["study"]
    assert len(collapsed["study"]) == 1
    assert collapsed["study"][0]["executionStatus"] == expected_status


# ---------------------------------------------------------
# 2. Dataset order independence
# ---------------------------------------------------------


@pytest.mark.parametrize(
    "first_status, second_status",
    [
        (SUCCESS, ISSUE),
        (SUCCESS, ERROR),
        (ISSUE, ERROR),
        (SUCCESS, SUCCESS),
        (SKIPPED, SKIPPED),
    ],
)
def test_study_result_independent_of_dataset_order(engine, first_status, second_status):
    ae_result = make_result(first_status, "AE")
    xo_result = make_result(second_status, "XO")

    ae_first = {
        "AE": [ae_result],
        "XO": [xo_result],
    }

    xo_first = {
        "XO": [xo_result],
        "AE": [ae_result],
    }

    assert engine._collapse_to_study_result(
        ae_first
    ) == engine._collapse_to_study_result(xo_first)


# ---------------------------------------------------------
# 3. Identical study-wide violations
# ---------------------------------------------------------


@pytest.mark.parametrize("missing_domain", ["DM", "TS"])
def test_identical_study_violations_reported_once(engine, missing_domain):
    violation = make_error({missing_domain: "Not in dataset"})

    results = {
        "AE": [make_result(ISSUE, errors=[violation])],
        "XO": [make_result(ISSUE, errors=[violation])],
        "EC": [make_result(ISSUE, errors=[violation])],
    }

    collapsed = engine._collapse_to_study_result(results)

    assert len(collapsed["study"]) == 1

    result = collapsed["study"][0]

    assert result["executionStatus"] == ISSUE
    assert result["dataset"] == "STUDY"
    assert result["errors"] == [violation]


# ---------------------------------------------------------
# 4. Preserve multiple legitimate failing rows
# ---------------------------------------------------------


def test_preserve_multiple_failing_rows(engine):
    errors = [
        make_error({"domain": "TA"}, row=1),
        make_error({"domain": "TM"}, row=2),
    ]

    results = {
        "AE": [make_result(ISSUE, errors=errors)],
        "XO": [make_result(ISSUE, errors=errors)],
    }

    collapsed = engine._collapse_to_study_result(results)

    assert len(collapsed["study"]) == 1
    assert collapsed["study"][0]["errors"] == errors


# ---------------------------------------------------------
# 5. Empty result handling
# ---------------------------------------------------------


def test_empty_study_results(engine):
    collapsed = engine._collapse_to_study_result({})

    assert collapsed == {"study": []}


def test_empty_dataset_result_lists(engine):
    collapsed = engine._collapse_to_study_result(
        {
            "AE": [],
            "XO": [],
        }
    )

    assert collapsed == {"study": []}


# ---------------------------------------------------------
# 6. Multiple results within one dataset
# ---------------------------------------------------------


def test_status_precedence_within_dataset(engine):
    results = {
        "AE": [
            make_result(SUCCESS, "AE"),
            make_result(ISSUE, "AE"),
        ]
    }

    collapsed = engine._collapse_to_study_result(results)

    assert collapsed["study"][0]["executionStatus"] == ISSUE


# ---------------------------------------------------------
# 23. Unknown status precedence
# ---------------------------------------------------------


def test_unknown_status_precedence(engine):
    results = {
        "AE": [make_result(SUCCESS, "AE")],
        "XO": [make_result("invalid status", "XO")],
    }

    collapsed = engine._collapse_to_study_result(results)

    assert (
        collapsed["study"][0]["executionStatus"] == ExecutionStatus.UNKNOWN_STATUS.value
    )


# ---------------------------------------------------------
# 24. Preserve distinct study findings
# ---------------------------------------------------------


def test_select_distinct_study_findings_without_merging(engine):
    error_ta = make_error({"domain": "TA"}, row=1)
    error_tm = make_error({"domain": "TM"}, row=2)

    ae_result = make_result(ISSUE, "AE", errors=[error_ta])
    xo_result = make_result(ISSUE, "XO", errors=[error_tm])

    results = {
        "AE": [ae_result],
        "XO": [xo_result],
    }

    collapsed = engine._collapse_to_study_result(results)

    assert collapsed == {"study": [ae_result]}

    reversed_results = dict(reversed(list(results.items())))

    assert engine._collapse_to_study_result(reversed_results) == collapsed


# ---------------------------------------------------------
# 25. Consolidation must not mutate input results
# ---------------------------------------------------------


def test_study_consolidation_does_not_mutate_input(engine):
    results = {
        "AE": [
            make_result(
                ISSUE,
                errors=[make_error({"domain": "TA"})],
            )
        ],
        "XO": [
            make_result(
                ISSUE,
                errors=[make_error({"domain": "TM"})],
            )
        ],
    }

    original = deepcopy(results)

    engine._collapse_to_study_result(results)

    assert results == original


@pytest.mark.parametrize(
    "dataset_order",
    [
        ["AE", "XO"],
        ["XO", "AE"],
    ],
)
def test_validate_single_rule_study_order(engine, dataset_order):
    ae_result = make_result(SUCCESS, "AE")
    xo_result = make_result(
        ISSUE,
        "XO",
        errors=[make_error({"domain": "TA"}, "XO", 1)],
    )

    dataset_results = {
        "AE": [ae_result],
        "XO": [xo_result],
    }

    engine.data_service = Mock()
    engine.data_service.get_datasets.return_value = [
        SimpleNamespace(name=name, unsplit_name=name) for name in dataset_order
    ]

    engine.max_errors_per_rule = None
    engine.errors_per_dataset_flag = False

    engine.validate_single_dataset = Mock(
        side_effect=lambda rule, dataset: deepcopy(dataset_results[dataset.name])
    )

    rule = {
        "core_id": "CORE-TEST",
        "sensitivity": Sensitivity.STUDY.value,
        "conditions": {},
        "domains": {},
    }

    with patch(
        "cdisc_rules_engine.rules_engine."
        "ConditionCompositeFactory.get_condition_composite"
    ):
        result = engine.validate_single_rule(rule)

    assert result == {"study": [xo_result]}

    validation_order = [
        call.args[1].name for call in engine.validate_single_dataset.call_args_list
    ]

    assert validation_order == ["AE", "XO"]


def test_warn_on_inconsistent_study_findings(engine):
    ae_result = make_result(
        ISSUE,
        "AE",
        errors=[make_error({"domain": "TA"}, "AE", 1)],
    )

    xo_result = make_result(
        ISSUE,
        "XO",
        errors=[make_error({"domain": "TM"}, "XO", 1)],
    )

    results = {
        "XO": [xo_result],
        "AE": [ae_result],
    }

    with patch("cdisc_rules_engine.rules_engine.logger.warning") as warning:
        collapsed = engine._collapse_to_study_result(results, "CORE-TEST")

    assert collapsed == {"study": [ae_result]}

    warning.assert_called_once()

    message = warning.call_args.args[0]

    assert "CORE-TEST" in message
    assert "AE" in message
    assert "XO" in message


def test_no_warning_for_equivalent_study_findings(engine):
    ae_result = make_result(
        ISSUE,
        "AE",
        errors=[make_error({"domain": "TA"}, "AE", 1)],
    )

    xo_result = make_result(
        ISSUE,
        "XO",
        errors=[make_error({"domain": "TA"}, "XO", 2)],
    )

    with patch("cdisc_rules_engine.rules_engine.logger.warning") as warning:
        collapsed = engine._collapse_to_study_result(
            {
                "AE": [ae_result],
                "XO": [xo_result],
            },
            "CORE-TEST",
        )

    warning.assert_not_called()

    assert collapsed == {"study": [ae_result]}


def test_study_preserves_truncated_error_count(engine):
    ae_result = make_result(
        ISSUE,
        "AE",
        errors=[make_error({"domain": "TA"}, "AE", 1)],
    )

    xo_result = make_result(
        ISSUE,
        "XO",
        errors=[make_error({"domain": "TA"}, "XO", 1)],
    )

    ae_result["original_errors_len"] = 169
    xo_result["original_errors_len"] = 250

    with patch("cdisc_rules_engine.rules_engine.logger.warning") as warning:
        collapsed = engine._collapse_to_study_result(
            {
                "XO": [xo_result],
                "AE": [ae_result],
            },
            "CORE-002056",
        )

    selected = collapsed["study"][0]

    assert selected == ae_result
    assert selected["original_errors_len"] == 169
    assert len(selected["errors"]) == 1

    warning.assert_called_once()


@pytest.mark.parametrize(
    "dataset_order",
    [["AE", "XO"], ["XO", "AE"]],
)
def test_validate_study_with_per_dataset_error_limit(engine, dataset_order):
    dataset_results = {
        name: [
            make_result(
                ISSUE,
                name,
                errors=[
                    make_error({"domain": "TA"}, name, row)
                    for row in range(1, count + 1)
                ],
            )
        ]
        for name, count in [("AE", 169), ("XO", 250)]
    }

    engine.data_service = Mock()
    engine.data_service.get_datasets.return_value = [
        SimpleNamespace(name=name, unsplit_name=name) for name in dataset_order
    ]

    engine.max_errors_per_rule = 10
    engine.errors_per_dataset_flag = True

    engine.validate_single_dataset = Mock(
        side_effect=lambda rule, dataset: deepcopy(dataset_results[dataset.name])
    )

    rule = {
        "core_id": "CORE-002056",
        "sensitivity": Sensitivity.STUDY.value,
        "conditions": {},
        "domains": {},
    }

    with (
        patch(
            "cdisc_rules_engine.rules_engine."
            "ConditionCompositeFactory.get_condition_composite"
        ),
        patch("cdisc_rules_engine.rules_engine.logger.warning") as warning,
    ):
        result = engine.validate_single_rule(rule)

    assert len(result["study"]) == 1

    selected = result["study"][0]

    assert selected["dataset"] == "AE"
    assert selected["executionStatus"] == ISSUE
    assert selected["original_errors_len"] == 169
    assert len(selected["errors"]) == 10
    assert selected["errors"] == dataset_results["AE"][0]["errors"][:10]

    assert engine.validate_single_dataset.call_count == 2

    warning.assert_called_once()
