from abc import abstractmethod
from cdisc_rules_engine.models.library_metadata_container import (
    LibraryMetadataContainer,
)
from cdisc_rules_engine.services.define_xml.define_xml_reader_factory import (
    DefineXMLReaderFactory,
)
from cdisc_rules_engine.utilities.decorators import cached
from cdisc_rules_engine.utilities.sdtm_utilities import (
    get_corresponding_datasets,
    has_split_siblings,
    tag_source,
)
from typing import List, Optional
from cdisc_rules_engine.utilities import sdtm_utilities
from cdisc_rules_engine.utilities.rule_processor import RuleProcessor
from cdisc_rules_engine.models.dataset.dataset_interface import DatasetInterface
from cdisc_rules_engine.models.sdtm_dataset_metadata import SDTMDatasetMetadata
from cdisc_rules_engine.interfaces.data_service_interface import DataServiceInterface


class BaseDatasetBuilder:
    def __init__(
        self,
        rule,
        data_service: DataServiceInterface,
        cache_service,
        rule_processor: RuleProcessor,
        data_processor,
        dataset_metadata: SDTMDatasetMetadata,
        define_xml_path,
        standard,
        standard_version,
        standard_substandard,
        library_metadata=LibraryMetadataContainer(),
    ):
        self.data_service = data_service
        self.cache = cache_service
        self.cache_service = cache_service
        self.data_processor = data_processor
        self.rule_processor = rule_processor
        self.dataset_metadata = dataset_metadata
        self.rule = rule
        self.define_xml_path = define_xml_path
        self.standard = standard
        self.standard_version = standard_version
        self.standard_substandard = standard_substandard
        self.library_metadata = library_metadata
        self.dataset_implementation = self.data_service.dataset_implementation
        if isinstance(dataset_metadata, SDTMDatasetMetadata):
            # This is created to support the get_dataset cached decorator
            self.domain = dataset_metadata.unsplit_name
        self.name = self.__class__.__name__

    @abstractmethod
    def build(self) -> DatasetInterface:
        """
        Returns correct dataframe to operate on
        """
        pass

    def build_split_datasets(self, dataset_name: str, **kwargs) -> DatasetInterface:
        """
        Returns correct dataframe to operate on.
        Default implementation that temporarily sets dataset_metadata and calls build().
        """
        original_dataset_metadata = self.dataset_metadata
        try:
            self.dataset_metadata = self.data_service.get_raw_dataset_metadata(
                dataset_name=dataset_name
            )
            result = self.build(**kwargs)
            return result
        finally:
            self.dataset_metadata = original_dataset_metadata

    @cached("get_dataset")
    def get_dataset(self):
        # If validating dataset content, ensure split datasets are handled.
        include_split_datasets = bool(
            (self.rule.get("domains") or {}).get("include_split_datasets", False)
        )
        if (
            has_split_siblings(self.data_service.get_datasets(), self.dataset_metadata)
            and not include_split_datasets
        ):
            # Handle split datasets for content checks.
            # A content check is any check that is not in the list of rule types
            dataset: DatasetInterface = self.data_service.concat_split_datasets(
                func_to_call=self.build_split_datasets,
                datasets_metadata=get_corresponding_datasets(
                    self.data_service.get_datasets(), self.dataset_metadata
                ),
            )
        else:
            dataset: DatasetInterface = self.build()
            dataset = tag_source(dataset, self.dataset_metadata)
        return dataset

    def get_dataset_contents(self):
        include_split_datasets = bool(
            (self.rule.get("domains") or {}).get("include_split_datasets", False)
        )
        if (
            has_split_siblings(self.data_service.get_datasets(), self.dataset_metadata)
            and not include_split_datasets
        ):
            # Handle split datasets for content checks.
            # A content check is any check that is not in the list of rule types
            dataset: DatasetInterface = self.data_service.concat_split_datasets(
                func_to_call=self.data_service.get_dataset,
                datasets_metadata=get_corresponding_datasets(
                    self.data_service.get_datasets(), self.dataset_metadata
                ),
            )
        else:
            # single dataset, OR split dataset being processed independently
            dataset: DatasetInterface = self.data_service.get_dataset(
                dataset_name=self.dataset_metadata.name
            )
            dataset = tag_source(dataset, self.dataset_metadata)
        return dataset

    def get_define_xml_item_group_metadata_for_dataset(
        self, dataset_metadata: SDTMDatasetMetadata
    ) -> dict:
        """
        Gets Define XML item group metadata
        returns a dictionary containing the following keys:
            "define_dataset_name"
            "define_dataset_label"
            "define_dataset_location"
            "define_dataset_class"
            "define_dataset_structure"
            "define_dataset_is_non_standard"
            "define_dataset_variables"
            "define_dataset_variable_order"
            "define_dataset_key_sequence"
            "define_dataset_has_no_data"
        """

        define_xml_reader = DefineXMLReaderFactory.get_define_xml_reader(
            self.dataset_metadata.full_path,
            self.define_xml_path,
            self.data_service,
            self.cache,
        )
        return define_xml_reader.extract_dataset_metadata(
            dataset_metadata["dataset_name"]
        )

    def get_define_xml_item_group_metadata_for_domain(self, domain: str) -> List[dict]:
        """
        Gets Define XML item group metadata
        returns a list of dictionaries containing the following keys:
            "define_dataset_name"
            "define_dataset_label"
            "define_dataset_location"
            "define_dataset_class"
            "define_dataset_structure"
            "define_dataset_is_non_standard"
            "define_dataset_variables"
            "define_dataset_variable_order"
            "define_dataset_key_sequence"
            "define_dataset_has_no_data"
        """

        define_xml_reader = DefineXMLReaderFactory.get_define_xml_reader(
            self.dataset_metadata.full_path,
            self.define_xml_path,
            self.data_service,
            self.cache,
        )
        return define_xml_reader.extract_domain_metadata(domain)

    def get_define_xml_variables_metadata(self) -> List[dict]:
        """
        Gets Define XML variables metadata. Name and Domain combos for these types of datasets:
        | Name   | Domain |
        | ------ | ------ |
        | AE     | AE     |
        | QSPH   | QS     |
        | RELREC |        |
        | SUPPDM | DM     |
        """
        define_xml_reader = DefineXMLReaderFactory.get_define_xml_reader(
            self.dataset_metadata.full_path,
            self.define_xml_path,
            self.data_service,
            self.cache,
        )
        domain = self.dataset_metadata.domain or self.dataset_metadata.rdomain
        return define_xml_reader.extract_variables_metadata(
            domain_name=domain, name=self.dataset_metadata.name
        )

    def get_define_xml_value_level_metadata(self) -> List[dict]:
        """
        Gets Define XML value level metadata and returns it as dataframe.
        """
        define_xml_reader = DefineXMLReaderFactory.get_define_xml_reader(
            self.dataset_metadata.full_path,
            self.define_xml_path,
            self.data_service,
            self.cache,
        )
        return define_xml_reader.extract_value_level_metadata(
            domain_name=self.dataset_metadata.domain
        )

    @staticmethod
    def add_row_number(dataframe: DatasetInterface) -> None:
        dataframe["row_number"] = list(range(1, len(dataframe.data) + 1))

    def get_define_metadata(self):
        define_xml_reader = DefineXMLReaderFactory.get_define_xml_reader(
            self.dataset_metadata.full_path,
            self.define_xml_path,
            self.data_service,
            self.cache,
        )
        return define_xml_reader.read()

    def get_library_variables_metadata(self) -> DatasetInterface:
        # TODO: Update to support other standard types
        if (
            not self.dataset_metadata.domain
            and self.dataset_metadata.is_supp
            and self.dataset_metadata.rdomain
        ):
            domain = "SUPPQUAL"
        else:
            domain = self.dataset_metadata.domain
        variables: List[dict] = sdtm_utilities.get_variables_metadata_from_standard(
            library_metadata=self.library_metadata,
            data_service=self.data_service,
            dataset_metadata=self.dataset_metadata,
        )
        variables_metadata: dict = self.library_metadata.variables_metadata.get(
            domain, {}
        )
        for variable in variables:
            variable["ccode"] = ""
            variable["has_codelist"] = False
            variable_metadata: Optional[dict] = variables_metadata.get(variable["name"])
            if variable_metadata:
                if "_links" in variable and "codelist" in variable["_links"]:
                    first_codelist = variable["_links"]["codelist"][0]
                    codelist_code = first_codelist["href"].split("/")[-1]
                    variable["ccode"] = codelist_code
                    variable["has_codelist"] = True
            if "role" not in variable:
                variable["role"] = ""
            if "core" not in variable:
                variable["core"] = ""

        for var in variables:
            replacement_domain = self.dataset_metadata.domain or ""
            var["name"] = var["name"].replace("--", replacement_domain)

        if not variables:
            import pandas as pd

            df = pd.DataFrame(columns=["library_variable_name"])
            return self.dataset_implementation(df)

        dataset = self.dataset_implementation.from_records(variables)
        dataset.data = dataset.data.add_prefix("library_variable_")
        return dataset
