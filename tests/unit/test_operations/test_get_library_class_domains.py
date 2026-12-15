import pytest

from cdisc_rules_engine.config.config import ConfigService
from cdisc_rules_engine.models.library_metadata_container import (
    LibraryMetadataContainer,
)
from cdisc_rules_engine.models.operation_params import OperationParams
from cdisc_rules_engine.operations.get_library_class_domains import (
    GetLibraryClassDomains,
)
from cdisc_rules_engine.services.cache import InMemoryCacheService
from cdisc_rules_engine.services.data_services import LocalDataService


@pytest.mark.parametrize(
    "metadata_class, domain_class",
    [
        ("TRIAL DESIGN", "TRIAL DESIGN"),
        ("Trial Design", "TRIAL DESIGN"),
        ("Trial Design", "Trial Design"),
        ("Trial Design", "trial design"),
        ("TRIAL DESIGN", "Trial Design"),
        ("Trial Design", "TrIaL DeSiGn"),
        ("trial design", "TRIAL DESIGN"),
    ],
)
def test_get_library_class_domains(
    operation_params: OperationParams,
    metadata_class: str,
    domain_class: str,
):
    """
    Test that get_library_class_domains returns the correct domains for a given class.
    """
    standard_metadata = {
        "classes": [
            {
                "name": metadata_class,
                "datasets": [
                    {"name": "TA"},
                    {"name": "TE"},
                    {"name": "TI"},
                    {"name": "TS"},
                    {"name": "TV"},
                ],
            },
            {
                "name": "EVENTS",
                "datasets": [
                    {"name": "AE"},
                    {"name": "CE"},
                    {"name": "DS"},
                ],
            },
            {
                "name": "FINDINGS",
                "datasets": [
                    {"name": "LB"},
                    {"name": "VS"},
                    {"name": "EG"},
                ],
            },
        ]
    }

    operation_params.standard = "sdtmig"
    operation_params.standard_version = "3-4"
    operation_params.domain_class = domain_class

    cache = InMemoryCacheService.get_instance()
    library_metadata = LibraryMetadataContainer(standard_metadata=standard_metadata)
    data_service = LocalDataService.get_instance(
        cache_service=cache, config=ConfigService()
    )

    operation = GetLibraryClassDomains(
        operation_params,
        operation_params.dataframe,
        cache,
        data_service,
        library_metadata,
    )

    domains = operation._execute_operation()

    expected_domains = {"TA", "TE", "TI", "TS", "TV"}
    assert domains == expected_domains, (
        f"Domain mismatch:\n" f"  Expected: {expected_domains}\n" f"  Got: {domains}"
    )


def test_get_library_class_domains_no_filter(operation_params: OperationParams):
    """
    Test that get_library_class_domains returns all domains when no class filter is provided.
    """
    standard_metadata = {
        "classes": [
            {
                "name": "TRIAL DESIGN",
                "datasets": [
                    {"name": "TA"},
                    {"name": "TE"},
                ],
            },
            {
                "name": "EVENTS",
                "datasets": [
                    {"name": "AE"},
                    {"name": "DS"},
                ],
            },
        ]
    }

    operation_params.standard = "sdtmig"
    operation_params.standard_version = "3-4"

    cache = InMemoryCacheService.get_instance()
    library_metadata = LibraryMetadataContainer(standard_metadata=standard_metadata)
    data_service = LocalDataService.get_instance(
        cache_service=cache, config=ConfigService()
    )

    operation = GetLibraryClassDomains(
        operation_params,
        operation_params.dataframe,
        cache,
        data_service,
        library_metadata,
    )

    domains = operation._execute_operation()

    expected_domains = {"TA", "TE", "AE", "DS"}
    assert domains == expected_domains, (
        f"Domain mismatch:\n" f"  Expected: {expected_domains}\n" f"  Got: {domains}"
    )


def test_get_library_class_domains_empty_class(operation_params: OperationParams):
    """
    Test that get_library_class_domains returns empty set for non-existent class.
    """
    standard_metadata = {
        "classes": [
            {
                "name": "TRIAL DESIGN",
                "datasets": [
                    {"name": "TA"},
                ],
            },
        ]
    }

    operation_params.standard = "sdtmig"
    operation_params.standard_version = "3-4"
    operation_params.domain_class = "Nonexistent Class"

    cache = InMemoryCacheService.get_instance()
    library_metadata = LibraryMetadataContainer(standard_metadata=standard_metadata)
    data_service = LocalDataService.get_instance(
        cache_service=cache, config=ConfigService()
    )

    operation = GetLibraryClassDomains(
        operation_params,
        operation_params.dataframe,
        cache,
        data_service,
        library_metadata,
    )

    domains = operation._execute_operation()

    assert domains == set(), f"Expected empty set, got: {domains}"


@pytest.mark.parametrize(
    "domain_class, expected_domains",
    [
        (None, {"TA", "TE", "AE", "DM", "LB"}),
        ("", {"TA", "TE", "AE", "DM", "LB"}),
        ("TRIAL DESIGN", {"TA", "TE"}),
        ("events", {"AE"}),
        ("nonexistent", set()),
    ],
)
def test_library_class_domains_edge_cases(
    domain_class, expected_domains
):
    standard_metadata = {
        "classes": [
            {
                "name": "Trial Design",
                "datasets": [
                    {"name": "TA"},
                    {"name": "TE"},
                ],
            },
            {
                "name": "Events",
                "datasets": [{"name": "AE"}],
            },
            {
                "datasets": [{"name": "DM"}],
            },
            {
                "name": None,
                "datasets": [{"name": "LB"}],
            },
        ]
    }

    operation = GetLibraryClassDomains.__new__(
        GetLibraryClassDomains
    )

    assert operation._extract_domains(
        standard_metadata, domain_class
    ) == expected_domains
