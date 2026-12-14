"""
This module contains unit tests for DefineXMLReader class.
"""

from pathlib import Path
from typing import List
from unittest.mock import MagicMock
import xml.etree.ElementTree as ET

import pytest

from cdisc_rules_engine.exceptions.custom_exceptions import (
    DomainNotFoundInDefineXMLError,
)
from cdisc_rules_engine.services.define_xml.base_define_xml_reader import (
    BaseDefineXMLReader,
)
from cdisc_rules_engine.services.define_xml.define_xml_reader_factory import (
    DefineXMLReaderFactory,
)
from cdisc_rules_engine.services.define_xml.define_xml_reader_2_1 import (
    DefineXMLReader21,
)
from cdisc_rules_engine.services.define_xml.define_xml_reader_2_0 import (
    DefineXMLReader20,
)

resources_path: Path = Path(__file__).parent.parent.joinpath("resources")
test_define_2_0_file_path: Path = resources_path.joinpath("test_defineV20-SDTM.xml")
test_define_file_path: Path = resources_path.joinpath("test_defineV22-SDTM.xml")


def test_init_from_filename_v2_1():
    """
    Unit test for DefineXMLReader.from_filename constructor.
    """
    reader = DefineXMLReaderFactory.from_filename(test_define_file_path)
    assert isinstance(reader, DefineXMLReader21)


def test_init_from_filename_v2_0():
    """
    Unit test for DefineXMLReader.from_filename constructor.
    """
    reader = DefineXMLReaderFactory.from_filename(test_define_2_0_file_path)
    assert isinstance(reader, DefineXMLReader20)


def test_init_from_file_contents():
    """
    Unit test for DefineXMLReader.from_file_contents constructor.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        assert isinstance(reader, BaseDefineXMLReader)


def test_read_define_xml():
    """
    Unit test for DefineXMLReader.read function.
    The test uses from_file_contents constructor because
    it is the most common use case for the class.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        metadata: List[dict] = reader.read()
        for item in metadata:
            assert isinstance(item, dict)
            assert list(item.keys()) == [
                "define_dataset_name",
                "define_dataset_label",
                "define_dataset_location",
                "define_dataset_domain",
                "define_dataset_class",
                "define_dataset_structure",
                "define_dataset_is_non_standard",
                "define_dataset_has_no_data",
            ]


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_domain_metadata(filename):
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        domain_metadata: dict = reader.extract_domain_metadata(domain_name="TS")
        assert domain_metadata == {
            "define_dataset_name": "TS",
            "define_dataset_label": "Trial Summary",
            "define_dataset_location": "ts.xml",
            "define_dataset_domain": "TS",
            "define_dataset_class": "TRIAL DESIGN",
            "define_dataset_structure": "One record per trial summary parameter value",
            "define_dataset_is_non_standard": "",
            "define_dataset_variables": [
                "STUDYID",
                "DOMAIN",
                "TSSEQ",
                "TSGRPID",
                "TSPARMCD",
                "TSPARM",
                "TSVAL",
                "TSVALNF",
                "TSVALCD",
                "TSVCDREF",
                "TSVCDVER",
            ],
            "define_dataset_variable_order": [
                "STUDYID",
                "DOMAIN",
                "TSSEQ",
                "TSGRPID",
                "TSPARMCD",
                "TSPARM",
                "TSVAL",
                "TSVALNF",
                "TSVALCD",
                "TSVCDREF",
                "TSVCDVER",
            ],
            "define_dataset_key_sequence": ["STUDYID", "TSPARMCD", "TSVAL", "TSSEQ"],
            "define_dataset_has_no_data": False,
        }


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_dataset_metadata(filename):
    """
    Unit test for DefineXMLReader.extract_dataset_metadata for TS dataset.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        dataset_metadata: dict = reader.extract_dataset_metadata(dataset_name="TS")
        assert dataset_metadata == {
            "define_dataset_name": "TS",
            "define_dataset_label": "Trial Summary",
            "define_dataset_location": "ts.xml",
            "define_dataset_domain": "TS",
            "define_dataset_class": "TRIAL DESIGN",
            "define_dataset_structure": "One record per trial summary parameter value",
            "define_dataset_is_non_standard": "",
            "define_dataset_variables": [
                "STUDYID",
                "DOMAIN",
                "TSSEQ",
                "TSGRPID",
                "TSPARMCD",
                "TSPARM",
                "TSVAL",
                "TSVALNF",
                "TSVALCD",
                "TSVCDREF",
                "TSVCDVER",
            ],
            "define_dataset_variable_order": [
                "STUDYID",
                "DOMAIN",
                "TSSEQ",
                "TSGRPID",
                "TSPARMCD",
                "TSPARM",
                "TSVAL",
                "TSVALNF",
                "TSVALCD",
                "TSVCDREF",
                "TSVCDVER",
            ],
            "define_dataset_key_sequence": ["STUDYID", "TSPARMCD", "TSVAL", "TSSEQ"],
            "define_dataset_has_no_data": False,
        }


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_variable_metadata(filename):
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        variable_metadata: List[dict] = reader.extract_variables_metadata(
            domain_name="EX"
        )
        expected_variables = {
            "EXSEQ",
            "EXTRT",
            "EXDOSE",
            "EXDOSU",
            "EXDOSFRM",
            "EXSTDTC",
            "EXENDTC",
            "EXSTDY",
            "EXENDY",
            "STUDYID",
            "DOMAIN",
            "USUBJID",
            "SPDEVID",
            "EXDOSFRQ",
            "EXROUTE",
            "EXLOT",
            "EPOCH",
        }
        expected_exroute_metadata = {
            "define_variable_name": "EXROUTE",
            "define_variable_label": "Route of Administration",
            "define_variable_data_type": "text",
            "define_variable_size": 12,
            "define_variable_role": "Variable Qualifier",
            "define_variable_ccode": "C66729",
            "define_variable_allowed_terms": ["Subcutaneous Route of Administration"],
            "define_variable_origin_type": "Predecessor",
            "define_variable_is_collected": False,
            "define_variable_order_number": 11,
            "define_variable_has_comment": True,
            "define_variable_has_method": False,
        }
        expected_exdose_metadata = {
            "define_variable_name": "EXDOSE",
            "define_variable_data_type": "integer",
            "define_variable_origin_type": "Derived",
            "define_variable_is_collected": False,
            "define_variable_has_comment": False,
            "define_variable_has_method": True,
        }
        for index, variable in enumerate(variable_metadata):
            assert variable["define_variable_name"] in expected_variables
            if (
                variable["define_variable_name"]
                == expected_exroute_metadata["define_variable_name"]
            ):
                for key in expected_exroute_metadata.keys():
                    assert variable[key] == expected_exroute_metadata[key]
            if (
                variable["define_variable_name"]
                == expected_exdose_metadata["define_variable_name"]
            ):
                for key in expected_exdose_metadata.keys():
                    assert variable[key] == expected_exdose_metadata[key]

            assert variable["define_variable_order_number"] == index + 1


@pytest.mark.parametrize("filename", [test_define_file_path])
def test_extract_variable_metadata_when_one_ordernumber_non_1_based(filename):
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        variable_metadata: List[dict] = reader.extract_variables_metadata(
            domain_name="AE"
        )
        for index, variable in enumerate(variable_metadata):
            if index == 0:
                assert variable["define_variable_order_number"] != index + 1
            else:
                assert variable["define_variable_order_number"] == index + 1


def test_extract_variable_metadata_with_has_no_data():
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        variable_metadata: List[dict] = reader.extract_variables_metadata(
            domain_name="AE"
        )
        target_variable = next(
            iter(
                [
                    variable
                    for variable in variable_metadata
                    if variable["define_variable_name"] == "AEHLT"
                ]
            )
        )
        assert target_variable["define_variable_has_no_data"] == "Yes"


@pytest.mark.parametrize(
    "define_file_path, domain_name, define_variable_name, expected",
    [
        (
            test_define_2_0_file_path,
            "AE",
            "AEACN",
            True,
        ),
        (
            test_define_2_0_file_path,
            "AE",
            "AEBODSYS",
            False,
        ),
        (
            test_define_2_0_file_path,
            "LB",
            "LBCAT",
            False,
        ),
        (
            test_define_file_path,
            "AE",
            "AEACN",
            True,
        ),
        (
            test_define_file_path,
            "AE",
            "AEBODSYS",
            False,
        ),
        (
            test_define_file_path,
            "LB",
            "LBSEQ",
            False,
        ),
    ],
)
def test_define_variable_is_collected(
    define_file_path, domain_name, define_variable_name, expected
):
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        variable_metadata: List[dict] = reader.extract_variables_metadata(
            domain_name=domain_name
        )
        variable = [
            variable
            for variable in variable_metadata
            if variable["define_variable_name"] == define_variable_name
        ]
        assert len(variable) == 1
        assert variable[0]["define_variable_is_collected"] == expected


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_value_level_metadata(filename):
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        value_level_metadata: dict = reader.extract_value_level_metadata(
            domain_name="AE"
        )
        assert len(value_level_metadata) == 2
        for vlm in value_level_metadata:
            assert vlm["define_variable_name"] == "AETERM"
        mock_invalid_length_row_data = {"AETERM": "A" * 201}
        mock_invalid_type_row_data = {"AETERM": 201}
        mock_valid_row_data = {"AETERM": "A" * 200}
        mock_filter_pass_row_data = {"AETERM": "INJECTION SITE REACTION"}
        mock_filter_fail_row_data = {"AETERM": "ALL_GOOD"}
        assert (
            value_level_metadata[0]["type_check"](mock_invalid_type_row_data) is False
        )
        assert (
            value_level_metadata[0]["length_check"](mock_invalid_length_row_data)
            is False
        )
        assert value_level_metadata[0]["type_check"](mock_valid_row_data) is True
        assert value_level_metadata[0]["length_check"](mock_valid_row_data) is True
        assert value_level_metadata[0]["filter"](mock_filter_pass_row_data) is True
        assert value_level_metadata[0]["filter"](mock_filter_fail_row_data) is False


def test_extract_domain_metadata_not_found():
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    Test the case when requested domain is not found in Define XML.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        with pytest.raises(DomainNotFoundInDefineXMLError):
            reader.extract_domain_metadata(domain_name="not found domain")


def test_validate_schema():
    """
    Unit test for DefineXMLReader.validate_schema function.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        assert reader.validate_schema() is True


def test_extract_variable_metadata_not_found():
    """
    Unit test for DefineXMLReader.extract_domain_metadata function.
    Test the case when requested domain is not found in Define XML.
    """
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        with pytest.raises(DomainNotFoundInDefineXMLError):
            reader.extract_variables_metadata(domain_name="not found domain")


def test_get_domain_key_sequence():
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        ec_key_sequence: dict = reader.get_domain_key_sequence(domain_name="EC")
        assert ec_key_sequence == ["STUDYID", "USUBJID", "ECTRT", "ECSTDTC", "ECREASOC"]


def test_get_domain_key_sequence_for_supp():
    with open(test_define_file_path, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        suppec_key_sequence: dict = reader.get_domain_key_sequence(domain_name="SUPPEC")
        assert suppec_key_sequence == [
            "STUDYID",
            "RDOMAIN",
            "USUBJID",
            "IDVAR",
            "IDVARVAL",
            "QNAM",
        ]


@pytest.mark.parametrize("dictionary_type, expected_version", [("meddra", "22.0")])
def test_read_dictionary_version(dictionary_type, expected_version):
    with open(test_define_file_path, "rb") as file:
        contents = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        version = reader.get_external_dictionary_version(dictionary_type)
    assert version == expected_version


@pytest.mark.parametrize(
    "filename,has_no_data",
    [
        (
            test_define_file_path,
            True,
        ),  # NV domain in test_defineV22-SDTM.xml has def:HasNoData="Yes"
    ],
)
def test_extract_domain_metadata_nv_has_no_data(filename, has_no_data):
    """
    Unit test for DefineXMLReader.extract_domain_metadata for NV domain with has_no_data.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        domain_metadata: dict = reader.extract_domain_metadata(domain_name="NV")
        assert domain_metadata["define_dataset_has_no_data"] == has_no_data
        assert domain_metadata["define_dataset_name"] == "NV"
        assert domain_metadata["define_dataset_domain"] == "NV"
        # Check that at least one expected variable is present
        for v in ["NVSEQ", "NVTESTCD", "NVTEST"]:
            assert v in domain_metadata["define_dataset_variables"]


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_dataset_metadata_with_ordernumber(filename):
    """
    Unit test for DefineXMLReader.extract_dataset_metadata function.
    Tests that define_dataset_variable_order respects OrderNumber attributes.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        dataset_metadata: dict = reader.extract_dataset_metadata(dataset_name="SE")
        assert "define_dataset_variables" in dataset_metadata
        assert "define_dataset_variable_order" in dataset_metadata
        assert isinstance(dataset_metadata["define_dataset_variables"], list)
        assert isinstance(dataset_metadata["define_dataset_variable_order"], list)
        assert len(dataset_metadata["define_dataset_variables"]) == len(
            dataset_metadata["define_dataset_variable_order"]
        )
        assert dataset_metadata["define_dataset_variable_order"][0] == "STUDYID"
        assert dataset_metadata["define_dataset_variable_order"][1] == "DOMAIN"
        assert dataset_metadata["define_dataset_variable_order"][2] == "USUBJID"
        assert dataset_metadata["define_dataset_variable_order"][3] == "SESEQ"
        assert dataset_metadata["define_dataset_variable_order"][4] == "ETCD"


@pytest.mark.parametrize(
    "filename", [(test_define_file_path), (test_define_2_0_file_path)]
)
def test_extract_dataset_metadata_without_ordernumber(filename):
    """
    Unit test for DefineXMLReader.extract_dataset_metadata function.
    Tests that define_dataset_variable_order uses XML document order when OrderNumber is not present.
    """
    with open(filename, "rb") as file:
        contents: bytes = file.read()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        dataset_metadata: dict = reader.extract_dataset_metadata(dataset_name="TS")
        assert "define_dataset_variables" in dataset_metadata
        assert "define_dataset_variable_order" in dataset_metadata
        assert (
            dataset_metadata["define_dataset_variable_order"]
            == dataset_metadata["define_dataset_variables"]
        )


class TestNormalizationInConstructors:

    def test_from_file_contents_original_version_preserved(self):
        contents = resources_path.joinpath("test_defineV21-SDTM.xml").read_bytes()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        assert reader._original_define_version == "2.1.0"

    def test_from_file_contents_original_version_none_for_v20(self):
        contents = resources_path.joinpath("test_defineV20-SDTM.xml").read_bytes()
        reader = DefineXMLReaderFactory.from_file_contents(contents)
        assert reader._original_define_version is None

    def test_from_file_contents_patched_version_normalized(self):
        original = resources_path.joinpath("test_defineV21-SDTM.xml").read_text(
            encoding="utf-8"
        )
        patched = original.replace(
            'def:DefineVersion="2.1.0"', 'def:DefineVersion="2.1.7"'
        )
        reader = DefineXMLReaderFactory.from_file_contents(patched)
        assert isinstance(reader, DefineXMLReader21)
        assert reader._original_define_version == "2.1.7"

    def test_from_filename_original_version_preserved(self):
        reader = DefineXMLReaderFactory.from_filename(
            resources_path.joinpath("test_defineV21-SDTM.xml")
        )
        assert reader._original_define_version == "2.1.0"

    def test_from_filename_original_version_none_for_v20(self):
        reader = DefineXMLReaderFactory.from_filename(
            resources_path.joinpath("test_defineV20-SDTM.xml")
        )
        assert reader._original_define_version is None

    def test_from_filename_patched_version_normalized(self, tmp_path):
        original = resources_path.joinpath("test_defineV21-SDTM.xml").read_text(
            encoding="utf-8"
        )
        patched = original.replace(
            'def:DefineVersion="2.1.0"', 'def:DefineVersion="2.1.5"'
        )
        tmp_file = tmp_path / "define_patched.xml"
        tmp_file.write_text(patched, encoding="utf-8")
        reader = DefineXMLReaderFactory.from_filename(str(tmp_file))
        assert isinstance(reader, DefineXMLReader21)
        assert reader._original_define_version == "2.1.5"


class TestGetExtensibleCodelistMappings:
    @staticmethod
    def _make_codelist(name, coded_values_extended, alias_list):
        """Helper to build a mock CodeList object."""
        codelist = MagicMock()
        codelist.Name = name

        items = []
        for value, is_extended in coded_values_extended:
            item = MagicMock()
            item.CodedValue = value
            item.ExtendedValue = "Yes" if is_extended else "No"
            items.append(item)
        codelist.CodeListItem = items
        codelist.Alias = alias_list

        return codelist

    @staticmethod
    def _make_instance(codelists):
        """Create a minimal object with the method under test and mock loader."""
        instance = MagicMock()
        instance._odm_loader.MetaDataVersion.return_value.CodeList = codelists

        # Bind the real method to the mock instance
        from types import MethodType

        instance.get_extensible_codelist_mappings = MethodType(
            DefineXMLReader21.get_extensible_codelist_mappings, instance
        )
        return instance

    def test_empty_alias_list_is_skipped_without_error(self):
        """A codelist with extended values but Alias=[] must not raise and must be excluded."""
        alias = MagicMock()
        alias.Name = "C12345"

        codelists = [
            self._make_codelist("CodelistA", [("VAL1", True)], alias_list=[]),
            self._make_codelist("CodelistB", [("VAL2", True)], alias_list=[alias]),
        ]

        instance = self._make_instance(codelists)
        result = instance.get_extensible_codelist_mappings()

        assert "CodelistA" not in result, "Codelist with empty Alias should be excluded"
        assert "CodelistB" in result
        assert result["CodelistB"] == {
            "codelist": "C12345",
            "extended_values": ["VAL2"],
        }

    def test_none_alias_is_skipped_without_error(self):
        """A codelist where Alias is None must not raise and must be excluded."""
        codelists = [
            self._make_codelist("CodelistC", [("VAL3", True)], alias_list=None),
        ]

        instance = self._make_instance(codelists)

        result = instance.get_extensible_codelist_mappings()

        assert result == {}, "Codelist with None Alias should produce an empty mapping"


def test_clean_empty_attributes():
    """
    Test that BaseDefineXMLReader.clean_empty_attributes recursively strips
    empty and whitespace-only attributes from XML elements.
    """
    xml_str = """<root a="1" b="" c="   ">
        <child d="" e="valid">
            <grandchild f="" g="kept"/>
        </child>
    </root>"""
    elem = ET.fromstring(xml_str)
    BaseDefineXMLReader.clean_empty_attributes(elem)
    assert elem.attrib == {"a": "1"}
    child = elem.find("child")
    assert child is not None
    assert child.attrib == {"e": "valid"}
    grandchild = child.find("grandchild")
    assert grandchild is not None
    assert grandchild.attrib == {"g": "kept"}


def test_define_xml_with_empty_optional_attributes():
    """
    Ensure Define-XML containing empty optional attributes (e.g. IsReferenceData="", CommentOID="")
    loads successfully without triggering OdmlibTypeError or FailedSchemaValidation.
    """
    content = test_define_2_0_file_path.read_text(encoding="utf-8")
    # Replace valid IsReferenceData="Yes" with empty IsReferenceData="" and add empty CommentOID=""
    assert 'IsReferenceData="Yes"' in content
    modified_content = content.replace(
        'IsReferenceData="Yes"',
        'IsReferenceData="" CommentOID=""',
        1,
    ).encode("utf-8")

    reader = DefineXMLReaderFactory.from_file_contents(modified_content)
    assert isinstance(reader, DefineXMLReader20)

    # Validate that reader can read study, parse without errors, and extract metadata
    study = reader.read()
    assert study is not None
    domain_meta = reader.extract_domain_metadata("TA")
    assert domain_meta is not None
    assert (
        domain_meta.get("is_reference_data") is None
        or domain_meta.get("is_reference_data") == ""
    )
