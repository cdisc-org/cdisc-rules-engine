import pandas as pd
from cdisc_rules_engine.dataset_builders.values_dataset_builder import (
    ValuesDatasetBuilder,
)


class ContentsDefineVariablesDatasetBuilder(ValuesDatasetBuilder):
    def build(self):
        """
        Returns a long dataset where each value in each row of the original dataset is
        a row in the new dataset.
        The define xml variable metadata corresponding to each row's variable is
        attached to each row.
        Columns available in the dataset are:
        "row_number",
        "variable_name",
        "variable_value",
        "define_variable_name",
        "define_variable_label",
        "define_variable_data_type",
        "define_variable_role",
        ...,
        """
        # get dataset contents and convert it from wide to long
        data_contents_long_df = ValuesDatasetBuilder.build(self)
        # get Define XML variable metadata for domain
        variables_metadata = self.get_define_xml_variables_metadata()
        if len(variables_metadata) == 0:
            variables_metadata_df = self.dataset_implementation(
                pd.DataFrame(columns=["define_variable_name"])
            )
        else:
            variables_metadata_df = self.dataset_implementation.from_records(
                variables_metadata
            )
        # merge dataset contents with define variable metadata
        merged = data_contents_long_df.merge(
            variables_metadata_df.data,
            how="outer",
            left_on="variable_name",
            right_on="define_variable_name",
        )
        return merged
