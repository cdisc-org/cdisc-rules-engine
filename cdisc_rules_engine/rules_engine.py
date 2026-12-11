from copy import deepcopy
from typing import List, Union
from dateutil.parser._parser import ParserError
import traceback
import pandas as pd

from business_rules import export_rule_data
from business_rules.engine import run
from cdisc_rules_engine.config import config as default_config
from cdisc_rules_engine.enums.execution_status import (
    ExecutionError,
    ExecutionStatus,
    SkippedReason,
)
from cdisc_rules_engine.enums.rule_types import RuleTypes
from cdisc_rules_engine.exceptions.custom_exceptions import (
    DatasetNotFoundError,
    DateTimeParserError,
    DomainNotFoundInDefineXMLError,
    InvalidJSONFormat,
    RuleFormatError,
    VariableMetadataNotFoundError,
    FailedSchemaValidation,
    DomainNotFoundError,
    InvalidSchemaProvidedError,
    SchemaNotFoundError,
    PreprocessingError,
    OperationError,
    DatasetBuilderError,
)
from cdisc_rules_engine.interfaces import (
    CacheServiceInterface,
    ConfigInterface,
    DataServiceInterface,
)
from cdisc_rules_engine.models.actions import COREActions
from cdisc_rules_engine.models.dataset import DaskDataset
from cdisc_rules_engine.models.dataset.dataset_interface import DatasetInterface
from cdisc_rules_engine.models.dataset_variable import DatasetVariable
from cdisc_rules_engine.models.failed_validation_entity import FailedValidationEntity
from cdisc_rules_engine.models.rule_conditions.condition_composite_factory import (
    ConditionCompositeFactory,
)
from cdisc_rules_engine.models.validation_error_container import (
    ValidationErrorContainer,
)
from cdisc_rules_engine.services import logger
from cdisc_rules_engine.services.cache import CacheServiceFactory
from cdisc_rules_engine.services.data_services import DataServiceFactory
from cdisc_rules_engine.utilities.jsonata_processor import JSONataProcessor
from cdisc_rules_engine.utilities.data_processor import DataProcessor
from cdisc_rules_engine.utilities.dataset_preprocessor import DatasetPreprocessor
from cdisc_rules_engine.utilities.rule_processor import RuleProcessor
from cdisc_rules_engine.utilities.utils import (
    serialize_rule,
)
from cdisc_rules_engine.dataset_builders import builder_factory
from cdisc_rules_engine.models.external_dictionaries_container import (
    ExternalDictionariesContainer,
)
from cdisc_rules_engine.models.sdtm_dataset_metadata import SDTMDatasetMetadata
from cdisc_rules_engine.enums.sensitivity import Sensitivity

pd.options.mode.copy_on_write = True


class RulesEngine:
    def __init__(
        self,
        cache: CacheServiceInterface = None,
        data_service: DataServiceInterface = None,
        config_obj: ConfigInterface = None,
        external_dictionaries: ExternalDictionariesContainer = ExternalDictionariesContainer(),
        **kwargs,
    ):
        self.config = config_obj or default_config
        self.standard = kwargs.get("standard")
        self.standard_version = (kwargs.get("standard_version") or "").replace(".", "-")
        self.standard_substandard = kwargs.get("standard_substandard") or None
        self.use_case = kwargs.get("use_case") or None
        self.library_metadata = kwargs.get("library_metadata")
        self.max_dataset_size = kwargs.get("max_dataset_size")
        self.dataset_paths = kwargs.get("dataset_paths")
        self.cache = cache or CacheServiceFactory(self.config).get_cache_service()
        data_service_factory = DataServiceFactory(
            config=self.config,
            cache_service=self.cache,
            standard=self.standard,
            standard_version=self.standard_version,
            standard_substandard=self.standard_substandard,
            library_metadata=self.library_metadata,
            max_dataset_size=self.max_dataset_size,
            encoding=kwargs.get("encoding"),
        )
        self.dataset_implementation = data_service_factory.get_dataset_implementation()
        kwargs["dataset_implementation"] = self.dataset_implementation
        self.data_service = data_service or data_service_factory.get_data_service(
            self.dataset_paths
        )
        self.rule_processor = RuleProcessor(
            self.data_service,
            self.cache,
            self.library_metadata,
        )
        self.data_processor = DataProcessor(self.data_service, self.cache)
        self.ct_packages = kwargs.get("ct_packages", [])
        self.external_dictionaries = external_dictionaries
        self.define_xml_path: str = kwargs.get("define_xml_path")
        self.validate_xml: bool = kwargs.get("validate_xml")
        self.jsonata_custom_functions: tuple[()] | tuple[tuple[str, str], ...] = (
            kwargs.get("jsonata_custom_functions", ())
        )
        self.max_errors_per_rule: int = kwargs.get("max_errors_per_rule")
        self.errors_per_dataset_flag: bool = kwargs.get(
            "errors_per_dataset_flag", False
        )

    def get_schema(self):
        return export_rule_data(DatasetVariable, COREActions)

    def get_first_dataset_path(self) -> str | None:
        if hasattr(self.data_service, "dataset_path"):
            return self.data_service.dataset_path
        elif (
            hasattr(self.data_service, "dataset_paths")
            and len(self.data_service.dataset_paths) == 1
        ):
            return self.data_service.dataset_paths[0]

    def validate_single_rule(self, rule: dict):  # noqa
        results = {}
        rule["conditions"] = ConditionCompositeFactory.get_condition_composite(
            rule["conditions"]
        )
        if rule.get("rule_type") == RuleTypes.JSONATA.value:
            results["json"] = self.validate_single_dataset(
                rule,
                SDTMDatasetMetadata(
                    name="json", full_path=self.get_first_dataset_path()
                ),
            )
        else:
            total_errors = 0
            for dataset_metadata in self.data_service.get_datasets():
                if (
                    self.max_errors_per_rule
                    and not self.errors_per_dataset_flag
                    and total_errors >= self.max_errors_per_rule
                ):
                    logger.info(
                        f"Rule {rule.get('core_id')}: Error limit ({self.max_errors_per_rule}) reached. "
                        f"Skipping remaining datasets."
                    )
                    break
                include_split = (rule["domains"] or {}).get(
                    "include_split_datasets", False
                )
                if dataset_metadata.unsplit_name in results and "domains" in rule:
                    if not include_split:
                        continue  # handling split datasets
                dataset_results = self.validate_single_dataset(
                    rule,
                    dataset_metadata,
                )
                if self.errors_per_dataset_flag and self.max_errors_per_rule:
                    self._truncate_dataset_errors(
                        dataset_results, rule, dataset_metadata
                    )
                if include_split:
                    results[dataset_metadata.name] = dataset_results
                else:
                    results[dataset_metadata.unsplit_name] = dataset_results
                if not self.errors_per_dataset_flag:
                    total_errors, limit_reached = (
                        self._update_total_errors_and_check_limit(
                            dataset_results, rule, dataset_metadata, total_errors
                        )
                    )
                    if limit_reached:
                        break
        if rule.get("sensitivity") == Sensitivity.STUDY.value:
            results = self._collapse_to_study_result(results)
        return results

    def _update_total_errors_and_check_limit(
        self, dataset_results, rule, dataset_metadata, total_errors
    ):
        for result in dataset_results:
            if result.get("executionStatus") == "success":
                total_errors += len(result.get("errors"))
                if (
                    self.max_errors_per_rule
                    and total_errors >= self.max_errors_per_rule
                ):
                    logger.info(
                        f"Rule {rule.get('core_id')}: Error limit ({self.max_errors_per_rule}) "
                        f"reached after processing {dataset_metadata.name}. "
                        f"Execution halted at {total_errors} total errors."
                    )
                    return total_errors, True
        return total_errors, False

    def _truncate_dataset_errors(self, dataset_results, rule, dataset_metadata):
        for result in dataset_results:
            if result.get("executionStatus") in [
                ExecutionStatus.ISSUE_REPORTED.value,
                ExecutionStatus.SUCCESS.value,
            ]:
                errors = result.get("errors", [])
                if len(errors) > self.max_errors_per_rule:
                    result["original_errors_len"] = len(errors)
                    result["errors"] = errors[: self.max_errors_per_rule]
                    logger.info(
                        f"Rule {rule.get('core_id')}: Truncated {len(errors)} errors to "
                        f"{self.max_errors_per_rule} for dataset {dataset_metadata.name}."
                    )

    def validate_single_dataset(
        self,
        rule: dict,
        dataset_metadata: SDTMDatasetMetadata,
    ) -> List[Union[dict, str]]:
        """
        This function is an entrypoint to validation process.
        It validates a given rule against datasets.
        """
        rule_ids = sorted(
            {
                ref[0]["Rule_Identifier"]["Id"]
                for ref in rule.get("reference", [])
                if ref and "Rule_Identifier" in ref[0]
            }
        )

        logger.info(
            f"Validating {dataset_metadata.name}. "
            f"core_id={rule.get('core_id')} rule_ids={','.join(rule_ids)}"
        )
        try:
            is_suitable, reason = self.rule_processor.is_suitable_for_validation(
                rule,
                dataset_metadata,
                self.standard,
                self.standard_substandard,
                self.use_case,
            )
            if is_suitable:
                result: List[Union[dict, str]] = self.validate_rule(
                    rule, dataset_metadata
                )
                logger.info(
                    f"Validated dataset {dataset_metadata.name}. Result = {result}"
                )
                if result:
                    return result
                else:
                    # No errors were generated, create success error container
                    return [
                        ValidationErrorContainer(
                            dataset=dataset_metadata.name,
                            domain=dataset_metadata.domain or dataset_metadata.rdomain,
                            errors=[],
                        ).to_representation()
                    ]
            else:
                logger.info(
                    f"Skipped dataset {dataset_metadata.name}. Reason: {reason}"
                )
                error_obj = FailedValidationEntity(
                    dataset=dataset_metadata.name,
                    error=SkippedReason.OUTSIDE_SCOPE.value,
                    message=reason,
                )
                return [
                    ValidationErrorContainer(
                        status=ExecutionStatus.SKIPPED.value,
                        message=reason,
                        dataset=dataset_metadata.name,
                        domain=dataset_metadata.domain
                        or dataset_metadata.rdomain
                        or "",
                        errors=[error_obj],
                    ).to_representation()
                ]
        except Exception as e:
            logger.trace(e)
            logger.error(f"""Error occurred during validation.
            Error: {e}
            Error Type: {type(e)}
            Error Message: {str(e)}
            Dataset Name: {dataset_metadata.name}
            Rule ID: {rule.get("core_id", "unknown")}
            Full traceback: {traceback.format_exc()}
            """)
            error_obj: ValidationErrorContainer = self.handle_validation_exceptions(
                e, dataset_metadata.name
            )
            error_obj.domain = dataset_metadata.domain or dataset_metadata.rdomain or ""
            # this wrapping into a list is necessary to keep return type consistent
            return [error_obj.to_representation()]

    def get_dataset_builder(
        self,
        rule: dict,
        dataset_metadata: SDTMDatasetMetadata,
    ):
        return builder_factory.get_service(
            rule.get("rule_type"),
            rule=rule,
            data_service=self.data_service,
            cache_service=self.cache,
            data_processor=self.data_processor,
            rule_processor=self.rule_processor,
            dataset_metadata=dataset_metadata,
            define_xml_path=self.define_xml_path,
            standard=self.standard,
            standard_version=self.standard_version,
            standard_substandard=self.standard_substandard,
            library_metadata=self.library_metadata,
            dataset_implementation=self.data_service.dataset_implementation,
        )

    def validate_rule(
        self,
        rule: dict,
        dataset_metadata: SDTMDatasetMetadata,
    ) -> List[Union[dict, str]]:
        """
         This function is an entrypoint for rule validation.
        It defines a rule validator based on its type and calls it.
        """
        kwargs = {}
        builder = self.get_dataset_builder(rule, dataset_metadata)
        try:
            dataset = builder.get_dataset()
        except FileNotFoundError as e:
            if "define.xml" in str(e).lower():
                rule_id = rule.get("core_id", "unknown")
                reason = (
                    f"Rule skipped - Define-XML file not provided. "
                    f"rule id={rule_id}, dataset={dataset_metadata.name}"
                )
                logger.info(
                    f"Skipped dataset {dataset_metadata.name}. Reason: {reason}"
                )
                error_obj = FailedValidationEntity(
                    dataset=dataset_metadata.name,
                    error=SkippedReason.OUTSIDE_SCOPE.value,
                    message=reason,
                )
                return [
                    ValidationErrorContainer(
                        status=ExecutionStatus.SKIPPED.value,
                        message=reason,
                        dataset=dataset_metadata.name,
                        domain=dataset_metadata.domain
                        or dataset_metadata.rdomain
                        or "",
                        errors=[error_obj],
                    ).to_representation()
                ]
            raise DatasetBuilderError(
                f"Failed to build dataset for rule validation. "
                f"Builder: {builder.__class__.__name__}, "
                f"Dataset: {dataset_metadata.name}, "
                f"Error: {str(e)}"
            )
        except Exception as e:
            raise DatasetBuilderError(
                f"Failed to build dataset for rule validation. "
                f"Builder: {builder.__class__.__name__}, "
                f"Dataset: {dataset_metadata.name}, "
                f"Error: {str(e)}"
            )
        # Update rule for certain rule types
        # SPECIAL CASES FOR RULE TYPES ###############################
        # TODO: Handle these special cases better.
        if self.library_metadata:
            kwargs["variable_codelist_map"] = (
                self.library_metadata.variable_codelist_map
            )
            kwargs["codelist_term_maps"] = (
                self.library_metadata.get_all_ct_package_metadata()
            )
        if rule.get("rule_type") == RuleTypes.JSONATA.value:
            return JSONataProcessor.execute_jsonata_rule(
                rule, dataset, self.jsonata_custom_functions
            )

        kwargs["ct_packages"] = list(self.ct_packages)

        logger.info(f"Using dataset build by: {builder.__class__}")
        return self.execute_rule(rule, dataset, dataset_metadata, **kwargs)

    def execute_rule(
        self,
        rule: dict,
        dataset: DatasetInterface,
        dataset_metadata: SDTMDatasetMetadata,
        value_level_metadata: List[dict] = None,
        variable_codelist_map: dict = None,
        codelist_term_maps: list = None,
        ct_packages: list = None,
    ) -> List[str]:
        """
        Executes the given rule on a given dataset.
        """
        if value_level_metadata is None:
            value_level_metadata = []
        if variable_codelist_map is None:
            variable_codelist_map = {}
        if codelist_term_maps is None:
            codelist_term_maps = []
        # Add conditions to rule for all variables if variables: all appears
        # in condition
        rule_copy = deepcopy(rule)
        if dataset.empty:
            rule_id = rule.get("core_id", "unknown")
            reason = (
                f"Dataset skipped - Dataset is empty after preprocessing and operations. "
                f"rule id={rule_id}, dataset={dataset_metadata.name}"
            )
            logger.info(f"Skipped dataset {dataset_metadata.name}. Reason: {reason}")
            error_obj = FailedValidationEntity(
                dataset=dataset_metadata.name,
                error=SkippedReason.EMPTY_DATASET.value,
                message=reason,
            )
            return [
                ValidationErrorContainer(
                    status=ExecutionStatus.SKIPPED.value,
                    message=reason,
                    dataset=dataset_metadata.name,
                    domain=dataset_metadata.domain or dataset_metadata.rdomain or "",
                    errors=[error_obj],
                ).to_representation()
            ]
        updated_conditions = RuleProcessor.duplicate_conditions_for_all_targets(
            rule["conditions"], dataset.columns.to_list()
        )
        rule_copy["conditions"].set_conditions(updated_conditions)
        # preprocess dataset
        if isinstance(dataset, DaskDataset):
            dataset = deepcopy(dataset)
        dataset_preprocessor = DatasetPreprocessor(
            dataset, dataset_metadata, self.data_service, self.cache
        )
        dataset = dataset_preprocessor.preprocess(rule_copy)
        dataset = self.rule_processor.perform_rule_operations(
            rule_copy,
            dataset,
            dataset_metadata,
            standard=self.standard,
            standard_version=self.standard_version,
            standard_substandard=self.standard_substandard,
            external_dictionaries=self.external_dictionaries,
            ct_packages=ct_packages,
            define_xml_path=self.define_xml_path,
        )
        if dataset.empty:
            rule_id = rule.get("core_id", "unknown")
            reason = (
                f"Dataset skipped - Dataset is empty after preprocessing and operations. "
                f"rule id={rule_id}, dataset={dataset_metadata.name}"
            )
            logger.info(f"Skipped dataset {dataset_metadata.name}. Reason: {reason}")
            error_obj = FailedValidationEntity(
                dataset=dataset_metadata.name,
                error=SkippedReason.EMPTY_DATASET.value,
                message=reason,
            )
            return [
                ValidationErrorContainer(
                    status=ExecutionStatus.SKIPPED.value,
                    message=reason,
                    dataset=dataset_metadata.name,
                    domain=dataset_metadata.domain or dataset_metadata.rdomain or "",
                    errors=[error_obj],
                ).to_representation()
            ]
        dataset_variable = DatasetVariable(
            dataset,
            column_prefix_map={"--": dataset_metadata.wildcard_replacement},
            value_level_metadata=value_level_metadata,
            column_codelist_map=variable_codelist_map,
            codelist_term_maps=codelist_term_maps,
        )
        results = []
        run(
            serialize_rule(rule_copy),  # engine expects a JSON serialized dict
            defined_variables=dataset_variable,
            defined_actions=COREActions(
                results,
                variable=dataset_variable,
                dataset_metadata=dataset_metadata,
                rule=rule,
                value_level_metadata=value_level_metadata,
            ),
        )
        return results

    def handle_validation_exceptions(  # noqa
        self, exception, filename: str
    ) -> ValidationErrorContainer:
        if isinstance(exception, DatasetNotFoundError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error="Dataset Not Found",
                message=exception.message,
            )
            message = "rule execution error"
        elif isinstance(exception, RuleFormatError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error="Rule format error",
                message=exception.message,
            )
            message = "rule execution error"
        elif isinstance(exception, AssertionError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error="Rule format error",
                message="Rule contains invalid operator",
            )
            message = "rule execution error"
        elif isinstance(exception, KeyError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=SkippedReason.COLUMN_NOT_FOUND_IN_DATA.value,
                message=exception.args[0],
            )
            message = "rule execution error"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.SKIPPED.value,
            )
        elif isinstance(exception, ParserError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=DateTimeParserError.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, DomainNotFoundInDefineXMLError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=DomainNotFoundInDefineXMLError.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, SchemaNotFoundError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=SchemaNotFoundError.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, InvalidSchemaProvidedError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=InvalidSchemaProvidedError.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, VariableMetadataNotFoundError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=VariableMetadataNotFoundError.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, InvalidJSONFormat):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=InvalidJSONFormat.description,
                message=exception.args[0],
            )
            message = "rule execution error"
        elif isinstance(exception, PreprocessingError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=PreprocessingError.description,
                message=str(exception),
            )
            message = "rule evaluation error - preprocessing failed"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.EXECUTION_ERROR.value,
            )

        elif isinstance(exception, OperationError):
            error_msg = getattr(exception, "message", None) or str(exception)
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=OperationError.description,
                message=error_msg,
            )
            message = "rule evaluation error - operation failed"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.EXECUTION_ERROR.value,
            )
        elif isinstance(exception, DatasetBuilderError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=DatasetBuilderError.description,
                message=str(exception),
            )
            message = "rule evaluation error - evaluation dataset failed to build"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.EXECUTION_ERROR.value,
            )
        elif isinstance(exception, FailedSchemaValidation):
            if self.validate_xml:
                error_obj = FailedValidationEntity(
                    error=FailedSchemaValidation.description,
                    message=exception.args[0],
                    dataset=filename,
                )
                message = "Schema Validation Error"
                errors = [error_obj]
                return ValidationErrorContainer(
                    errors=errors,
                    message=message,
                    status=ExecutionStatus.SUCCESS.value,
                    dataset=filename,
                )
            else:
                message = "Skipped because schema validation is off"
                error_obj = FailedValidationEntity(
                    error=SkippedReason.SCHEMA_VALIDATION_IS_OFF.value,
                    message=message,
                    dataset=filename,
                )
                errors = [error_obj]
                return ValidationErrorContainer(
                    dataset=filename,
                    errors=errors,
                    message=message,
                    status=ExecutionStatus.SKIPPED.value,
                )
        elif isinstance(exception, DomainNotFoundError):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=SkippedReason.DOMAIN_NOT_FOUND.value,
                message=str(exception),
            )
            message = "rule evaluation skipped - operation domain not found"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.SKIPPED.value,
            )
        elif isinstance(
            exception, AttributeError
        ) and "'NoneType' object has no attribute" in str(exception):
            error_obj = FailedValidationEntity(
                dataset=filename,
                error="Missing field during execution",
                message="Missing field during execution, rule may not be applicable- unable to process dataset",
            )
            message = "rule evaluation skipped - missing metadata"
            errors = [error_obj]
            return ValidationErrorContainer(
                dataset=filename,
                errors=errors,
                message=message,
                status=ExecutionStatus.EXECUTION_ERROR.value,
            )
        else:
            error_obj = FailedValidationEntity(
                dataset=filename,
                error=ExecutionError.AN_UNKNOWN_EXCEPTION_HAS_OCCURRED.value,
                message=str(exception),
            )
            message = "rule execution error"
        errors = [error_obj]
        return ValidationErrorContainer(
            dataset=filename,
            errors=errors,
            message=message,
            status=ExecutionStatus.EXECUTION_ERROR.value,
        )

    def _collapse_to_study_result(self, results: dict) -> dict:
        """
        For study sensitivity rules, collapse all per-dataset results into a single
        study-level result prioritizing results with findings, then successful executions,
        then execution errors, and lastly skipped datasets.
        """
        candidates = []
        for dataset_results in results.values():
            for result in dataset_results:
                candidates.append(result)
        if not candidates:
            first_key = next(iter(results))
            return {"study": results[first_key]}

        # Priority 1: Results with reported issues / conformance findings
        for res in candidates:
            status = res.get("executionStatus")
            errors = res.get("errors", [])
            if status == ExecutionStatus.ISSUE_REPORTED.value or (
                status == ExecutionStatus.SUCCESS.value and errors
            ):
                return {"study": [res]}

        # Priority 2: Clean success
        for res in candidates:
            if res.get("executionStatus") == ExecutionStatus.SUCCESS.value:
                return {"study": [res]}

        # Priority 3: Non-skipped (e.g. execution error)
        for res in candidates:
            if res.get("executionStatus") != ExecutionStatus.SKIPPED.value:
                return {"study": [res]}

        # Priority 4: Default to first candidate
        return {"study": [candidates[0]]}
