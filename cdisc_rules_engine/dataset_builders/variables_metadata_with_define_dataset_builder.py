import pandas as pd
from cdisc_rules_engine.dataset_builders.base_dataset_builder import BaseDatasetBuilder
from cdisc_rules_engine.models.dataset import DatasetInterface


class VariablesMetadataWithDefineDatasetBuilder(BaseDatasetBuilder):
    def build(self):
        """
        Returns the variable metadata from a given file.
        Returns a dataframe with the following columns:
        variable_name
        variable_order_number
        variable_label
        variable_size
        variable_data_type
        define_variable_name,
        define_variable_label,
        define_variable_data_type,
        define_variable_role,
        define_variable_size,
        define_variable_code,
        define_variable_format,
        define_variable_allowed_terms,
        define_variable_origin_type,
        define_variable_is_collected,
        define_variable_has_no_data,
        define_variable_order_number,
        define_variable_has_codelist,
        define_variable_codelist_coded_values,
        define_variable_codelist_coded_codes,
        define_variable_mandatory,
        define_variable_has_comment,
        define_variable_has_method
        """
        # get Define XML metadata for domain and use it as a rule comparator
        variable_metadata = self.get_define_xml_variables_metadata()
        # get dataset metadata and execute the rule
        content_metadata: DatasetInterface = self.data_service.get_variables_metadata(
            dataset_name=self.dataset_metadata.name
        )
        if variable_metadata is None or len(variable_metadata) == 0:
            define_metadata = self.dataset_implementation(
                pd.DataFrame(columns=["define_variable_name"])
            )
        else:
            define_metadata: DatasetInterface = (
                self.dataset_implementation.from_records(variable_metadata)
            )
        return content_metadata.merge(
            define_metadata.data,
            left_on="variable_name",
            right_on="define_variable_name",
            how="left",
        )
