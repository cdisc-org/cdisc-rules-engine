import itertools
import time
from functools import partial
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from multiprocessing.managers import SyncManager
from typing import List, Iterable, Callable

from cdisc_rules_engine.config import config
from cdisc_rules_engine.config.config import ConfigService
from cdisc_rules_engine.dummy_models.dummy_dataset import DummyDataset
from cdisc_rules_engine.enums.progress_parameter_options import ProgressParameterOptions
from cdisc_rules_engine.models.library_metadata_container import (
    LibraryMetadataContainer,
)
from cdisc_rules_engine.models.rule import Rule
from cdisc_rules_engine.models.rule_conditions import ConditionCompositeFactory
from cdisc_rules_engine.models.rule_validation_result import RuleValidationResult
from cdisc_rules_engine.models.sdtm_dataset_metadata import SDTMDatasetMetadata
from cdisc_rules_engine.models.validation_args import Validation_args
from cdisc_rules_engine.rules_engine import RulesEngine
from cdisc_rules_engine.exceptions.custom_exceptions import (
    LibraryMetadataNotFoundError,
)
from cdisc_rules_engine.services import logger as engine_logger
from cdisc_rules_engine.services.cache import (
    InMemoryCacheService,
    RedisCacheService,
)
from cdisc_rules_engine.services.data_services import (
    DataServiceFactory,
)
from cdisc_rules_engine.models.dataset import PandasDataset
from cdisc_rules_engine.services.data_services.dummy_data_service import (
    DummyDataService,
)
from cdisc_rules_engine.utilities.data_processor import DataProcessor
from cdisc_rules_engine.utilities.rule_processor import RuleProcessor
from cdisc_rules_engine.utilities.utils import (
    get_library_variables_metadata_cache_key,
    get_model_details_cache_key_from_ig,
    get_standard_details_cache_key,
    get_variable_codelist_map_cache_key,
    set_max_errors_per_rule,
)
from scripts.script_utils import (
    library_metadata_not_found_message,
    fill_cache_with_dictionaries,
    get_cache_service,
    get_library_metadata_from_cache,
    get_max_dataset_size,
    get_rules,
)
from cdisc_rules_engine.services.reporting import BaseReport, ReportFactory
from cdisc_rules_engine.utilities.progress_displayers import get_progress_displayer
from warnings import simplefilter
import os
from cdisc_rules_engine.constants.cache_constants import PUBLISHED_CT_PACKAGES

simplefilter(
    action="ignore", category=FutureWarning
)  # Suppress warnings coming from numpy
"""
Sync manager used to manage instances of the cache between processes.
Cache types are registered to this manager, and only one instance of the
cache is created at startup and provided to each process.
"""


class CacheManager(SyncManager):
    pass


def validate_single_rule(
    cache,
    datasets: Iterable[SDTMDatasetMetadata],
    args: Validation_args,
    library_metadata: LibraryMetadataContainer,
    rule: dict = None,
):
    rule["conditions"] = ConditionCompositeFactory.get_condition_composite(
        rule["conditions"]
    )
    max_dataset_size = max(datasets, key=lambda x: x.file_size).file_size
    max_errors_per_rule, per_dataset_flag = set_max_errors_per_rule(args)
    # call rule engine
    engine = RulesEngine(
        cache=cache,
        standard=args.standard,
        standard_version=args.version.replace(".", "-"),
        standard_substandard=args.substandard,
        use_case=args.use_case,
        external_dictionaries=args.external_dictionaries,
        ct_packages=args.controlled_terminology_package,
        define_xml_path=args.define_xml_path,
        library_metadata=library_metadata,
        max_dataset_size=max_dataset_size,
        dataset_paths=args.dataset_paths,
        validate_xml=args.validate_xml,
        jsonata_custom_functions=args.jsonata_custom_functions,
        max_errors_per_rule=max_errors_per_rule,
        errors_per_dataset_flag=per_dataset_flag,
        encoding=args.encoding,
    )
    results = engine.validate_single_rule(rule)
    results = list(itertools.chain(*results.values()))
    if args.progress == ProgressParameterOptions.VERBOSE_OUTPUT.value:
        engine_logger.log(f"{rule['core_id']} validation complete")
    return RuleValidationResult(rule, results)


def set_log_level(args):
    if args.log_level.lower() == "disabled":
        engine_logger.disabled = True
    else:
        engine_logger.disabled = False
        engine_logger.setLevel(args.log_level.lower())
    if args.progress == ProgressParameterOptions.VERBOSE_OUTPUT.value:
        engine_logger.disabled = False
        engine_logger.setLevel("verbose")


def initialize_logger(disabled, log_level):
    if disabled:
        engine_logger.disabled = True
    else:
        engine_logger.disabled = False
        engine_logger.setLevel(log_level)


def _convert_datasets_to_parquet_if_needed(
    data_service, created_files, large_dataset_validation: bool
):
    if not (large_dataset_validation and data_service.standard != "usdm"):
        return
    engine_logger.warning(
        "Large datasets must use parquet format, converting all datasets to parquet"
    )
    for dataset in data_service.get_datasets():
        file_path = dataset.full_path
        if file_path.endswith(".parquet"):
            continue
        num_rows, new_file = data_service.to_parquet(file_path)
        created_files.append(new_file)
        dataset.full_path = new_file
        dataset.record_count = num_rows
        dataset.original_path = file_path


def _handle_completed_future(future, rule) -> RuleValidationResult:
    rule_id = (
        rule.get("core_id")
        if isinstance(rule, dict)
        else getattr(rule, "id", str(rule))
    )
    try:
        return future.result()
    except BrokenProcessPool as e:
        engine_logger.error(f"Process pool broken while validating rule {rule_id}: {e}")
        return RuleValidationResult.from_execution_error(
            rule,
            f"Worker process terminated abruptly: {e}",
        )
    except Exception as e:
        engine_logger.error(f"Unexpected error executing rule {rule_id}: {e}")
        return RuleValidationResult.from_execution_error(
            rule,
            str(e),
        )


def _execute_rules_in_process_pool(
    rules: List[dict],
    shared_cache,
    datasets: Iterable[SDTMDatasetMetadata],
    args: Validation_args,
    library_metadata: LibraryMetadataContainer,
    initializer: Callable,
) -> Iterable[RuleValidationResult]:
    """
    Executes rules in parallel using ProcessPoolExecutor with crash supervision.
    Guarantees that worker crashes (e.g. SIGKILL / OOM) do not hang the runner
    and instead record a clean EXECUTION_ERROR result for uncompleted rules.
    """
    completed_rules = set()
    rule_list = list(rules)
    executor = ProcessPoolExecutor(
        max_workers=args.pool_size,
        initializer=initializer,
    )
    try:
        futures = {}
        for idx, rule in enumerate(rule_list):
            future = executor.submit(
                validate_single_rule,
                shared_cache,
                datasets,
                args,
                library_metadata,
                rule,
            )
            futures[future] = (idx, rule)

        try:
            for future in as_completed(futures):
                idx, rule = futures[future]
                completed_rules.add(idx)
                yield _handle_completed_future(future, rule)
        except BrokenProcessPool as e:
            engine_logger.error(f"Process pool terminated abruptly: {e}")
            for future, (idx, rule) in futures.items():
                if idx not in completed_rules:
                    completed_rules.add(idx)
                    yield RuleValidationResult.from_execution_error(
                        rule,
                        f"Worker process crashed: {e}",
                    )
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def run_validation(args: Validation_args):
    set_log_level(args)
    # fill cache
    CacheManager.register("RedisCacheService", RedisCacheService)
    CacheManager.register("InMemoryCacheService", InMemoryCacheService)
    manager = CacheManager()
    manager.start()
    created_files = []
    try:
        created_files = []
        shared_cache = get_cache_service(manager)
        engine_logger.info(f"Populating cache, cache path: {args.cache}")
        rules, skipped_rule_ids = get_rules(args)
        if len(rules) == 0:
            raise ValueError(
                "No rules were selected for this standard/version — "
                "nothing to execute, aborting before report generation"
            )
        library_metadata: LibraryMetadataContainer = get_library_metadata_from_cache(
            args
        )
        max_dataset_size = get_max_dataset_size(args.dataset_paths)
        standard = args.standard
        standard_version = args.version.replace(".", "-")
        standard_substandard = args.substandard
        data_service = DataServiceFactory(
            config,
            shared_cache,
            max_dataset_size=max_dataset_size,
            standard=standard,
            standard_version=standard_version,
            standard_substandard=standard_substandard,
            library_metadata=library_metadata,
            encoding=args.encoding,
            variables_csv_path=args.variables_csv_path,
            datasets_csv_path=args.datasets_csv_path,
        ).get_data_service(args.dataset_paths)
        # install dictionaries if needed
        dictionary_versions = fill_cache_with_dictionaries(
            shared_cache, args, data_service
        )
        large_dataset_validation: bool = (
            data_service.dataset_implementation != PandasDataset
        )
        datasets = data_service.get_datasets()
        _convert_datasets_to_parquet_if_needed(
            data_service,
            created_files,
            large_dataset_validation,
        )
        engine_logger.info(
            f"Running {len(rules)} rules against {len(datasets)} datasets"
        )
        start = time.time()
        results = []
        # instantiate logger in each child process to maintain log level
        initializer = partial(
            initialize_logger, engine_logger.disabled, engine_logger._logger.level
        )
        # run each rule in a separate process
        validation_results: Iterable[RuleValidationResult] = (
            _execute_rules_in_process_pool(
                rules,
                shared_cache,
                datasets,
                args,
                library_metadata,
                initializer,
            )
        )
        progress_handler: Callable = get_progress_displayer(args)
        results = progress_handler(rules, validation_results, results)

        for skipped_rule_id, message in skipped_rule_ids or []:
            engine_logger.info(message)
            results.append(
                RuleValidationResult.from_skipped_rule(skipped_rule_id, message)
            )

        # build all desired reports
        end = time.time()
        elapsed_time = end - start
        engine_logger.info("Done Rule execution, creating reports")
        reporting_factory = ReportFactory(
            results, elapsed_time, args, data_service, dictionary_versions
        )
        reporting_services: List[BaseReport] = reporting_factory.get_report_services()
        output_files = []
        for reporting_service in reporting_services:
            reporting_service.write_report()
            output_files.append(reporting_service._output_name)
        if len(output_files) == 1:
            print(f"Output: {output_files[0]}")
        else:
            print(f"Output: {', '.join(output_files)}")
    finally:
        if created_files:
            engine_logger.info(" Report generated, Cleaning up intermediate files")
            for file in created_files:
                try:
                    engine_logger.info(f"Deleting file {file}")
                    os.remove(file)
                except Exception as e:
                    engine_logger.warning(f"Failed to delete {file}: {e}")
        manager.shutdown()


def run_single_rule_validation(
    datasets,
    rule,
    define_xml: str = None,
    cache: InMemoryCacheService = None,
    standard: str = None,
    standard_version: str = "",
    standard_substandard: str = None,
    use_case: str = None,
    codelists=[],
) -> dict:
    datasets = [DummyDataset(dataset_data) for dataset_data in datasets]
    cache = cache or InMemoryCacheService()
    standard_details_cache_key = get_standard_details_cache_key(
        standard, standard_version, standard_substandard
    )
    variable_details_cache_key = get_library_variables_metadata_cache_key(
        standard, standard_version, standard_substandard
    )
    standard_metadata = cache.get(standard_details_cache_key)
    if not standard_metadata and standard and standard_version:
        raise LibraryMetadataNotFoundError(
            library_metadata_not_found_message(
                standard, standard_version, standard_substandard
            )
        )
    if standard_metadata:
        model_cache_key = get_model_details_cache_key_from_ig(standard_metadata)
        model_metadata = cache.get(model_cache_key)
    else:
        model_metadata = {}
    variable_codelist_cache_key = get_variable_codelist_map_cache_key(
        standard, standard_version, standard_substandard
    )

    ct_package_metadata = {}
    codelists = codelists or []
    for codelist in codelists:
        ct_package_metadata[codelist] = cache.get(codelist)

    library_metadata = LibraryMetadataContainer(
        standard_metadata=standard_metadata,
        model_metadata=model_metadata,
        variables_metadata=cache.get(variable_details_cache_key),
        variable_codelist_map=cache.get(variable_codelist_cache_key),
        ct_package_metadata=ct_package_metadata,
        published_ct_packages=cache.get(PUBLISHED_CT_PACKAGES),
    )
    if not standard and not standard_version and rule:
        standard = rule.get("Authorities")[0].get("Standards")[0].get("Name").lower()
        standard_substandard = (
            rule.get("Authorities")[0].get("Standards")[0].get("Substandard", None)
        )
        if standard_substandard is not None:
            standard_substandard = standard_substandard.lower()
        standard_version = rule.get("Authorities")[0].get("Standards")[0].get("Version")
    data_service = DummyDataService.get_instance(
        cache,
        ConfigService(),
        standard=standard,
        standard_version=standard_version,
        standard_substandard=standard_substandard,
        data=datasets,
        define_xml=define_xml,
        library_metadata=library_metadata,
    )
    engine = RulesEngine(
        cache,
        data_service,
        standard=standard,
        standard_version=standard_version,
        standard_substandard=standard_substandard,
        use_case=use_case,
        library_metadata=library_metadata,
    )
    engine.rule_processor = RuleProcessor(data_service, cache, library_metadata)
    engine.data_processor = DataProcessor(data_service, cache)
    rule = Rule.from_cdisc_metadata(rule)
    results = engine.validate_single_rule(rule)
    return results
