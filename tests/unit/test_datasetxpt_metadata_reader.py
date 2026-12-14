"""
This module contains unit tests for DatasetMetadataReader class.
"""

import os
from unittest.mock import patch

import pandas as pd
import pyreadstat
import pytest

from cdisc_rules_engine.exceptions.custom_exceptions import InvalidDatasetFormat
from cdisc_rules_engine.services.datasetxpt_metadata_reader import (
    DatasetXPTMetadataReader,
    normalize_pyreadstat_encoding,
)


def test_read_metadata():
    """
    Unit test for function read.
    Loads test .xpt file and extracts metadata.
    """
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_dataset.xpt"
    )
    reader = DatasetXPTMetadataReader(test_dataset_path, file_name="test_dataset.xpt")
    metadata: dict = reader.read()
    assert (
        metadata["dataset_name"] == "TEST_DATASET"
    ), "Wrong dataset name. Test file has been changed"
    assert (
        metadata["first_record"]["DOMAIN"] == "EX"
    ), "Wrong domain name. Test file has been changed"
    assert (
        metadata["dataset_label"] == "Exposure"
    ), "Wrong dataset label. Test file has been changed"
    assert (
        metadata["number_of_variables"] == 17
    ), "Wrong number of variables. Test file has been changed"
    assert (
        metadata["dataset_modification_date"] == "2020-08-21T09:14:26"
    ), "Incorrect modification date. Test file has been changed"
    assert isinstance(metadata["variable_labels"], list)
    assert isinstance(metadata["variable_names"], list)
    assert isinstance(metadata["variable_name_to_data_type_map"], dict)
    assert any(
        val in ["Char", "Num"]
        for val in metadata["variable_name_to_data_type_map"].values()
    )
    assert any(
        val not in ["string", "double", "Character", "Numeric"]
        for val in metadata["variable_name_to_data_type_map"].values()
    ), "pyreadstat values has not been converted"
    assert isinstance(metadata["variable_name_to_label_map"], dict)
    assert isinstance(metadata["variable_name_to_size_map"], dict)


def test_read_metadata_with_estimate():
    """
    Unit test for metadata read using estimate length for xpt file.
    """
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_dataset.xpt"
    )
    with patch.dict(os.environ, {"DATASET_SIZE_THRESHOLD": "1"}):
        reader = DatasetXPTMetadataReader(
            test_dataset_path, file_name="test_dataset.xpt"
        )
        assert reader._estimate_dataset_length is True
        assert reader.row_limit == 1

        metadata: dict = reader.read()
        assert (
            metadata["dataset_name"] == "TEST_DATASET"
        ), "Wrong dataset name. Test file has been changed"
        assert (
            metadata["first_record"]["DOMAIN"] == "EX"
        ), "Wrong domain name. Test file has been changed"
        assert (
            metadata["dataset_label"] == "Exposure"
        ), "Wrong dataset label. Test file has been changed"
        assert (
            metadata["number_of_variables"] == 17
        ), "Wrong number of variables. Test file has been changed"
        assert (
            metadata["dataset_length"] == 1583
        ), "Wrong estimated dataset length. Test file or estimator has been changed"
        assert (
            metadata["dataset_modification_date"] == "2020-08-21T09:14:26"
        ), "Incorrect modification date. Test file has been changed"
        assert isinstance(metadata["variable_labels"], list)
        assert isinstance(metadata["variable_names"], list)
        assert isinstance(metadata["variable_name_to_data_type_map"], dict)
        assert any(
            val in ["Char", "Num"]
            for val in metadata["variable_name_to_data_type_map"].values()
        )
        assert any(
            val not in ["string", "double", "Character", "Numeric"]
            for val in metadata["variable_name_to_data_type_map"].values()
        ), "pyreadstat values has not been converted"
        assert isinstance(metadata["variable_name_to_label_map"], dict)
        assert isinstance(metadata["variable_name_to_size_map"], dict)


def test_read_metadata_with_variable_formats():
    """
    Unit test for function read.
    Loads test .xpt file and extracts metadata.
    """
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_adam_dataset.xpt"
    )
    reader = DatasetXPTMetadataReader(
        test_dataset_path, file_name="test_adam_dataset.xpt"
    )
    metadata: dict = reader.read()
    assert metadata["variable_formats"] == [
        "",
        "",
        "",
        "",
        "",
        "DATE9.",
        "DATE9.",
        "DATE9.",
        "DATE9.",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "DATE9.",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]


def test_read_header():
    """
    Unit test for the method _read_header.
    Loads test .xpt file and reads the header, returning the start of the dataset.
    Mock_open cannot simulate partial read() behavior so normal file reading is employed.
    """
    test_dataset_path = f"{os.path.dirname(__file__)}/../resources/test_dataset.xpt"

    reader = DatasetXPTMetadataReader(test_dataset_path, file_name="test_dataset.xpt")
    start_index = reader._read_header(test_dataset_path)

    assert start_index == 3120


def test_calculate_dataset_length_with_mocked_header():
    """
    Unit test for the method _calculate_dataset_length with mocked _read_header.
    Calculates the length of the dataset based on the  and row size.
    """
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_dataset.xpt"
    )
    reader = DatasetXPTMetadataReader(test_dataset_path, file_name="test_dataset.xpt")

    # Mock the _read_header method to return a start position
    with patch.object(reader, "_read_header", return_value=3120):
        expected_length = 1583
        dataset_length = reader._calculate_dataset_length()

    assert dataset_length == expected_length


def test_read_empty_dataset_metadata():
    """
    Unit test for the read method.
    Passes an empty dataset and makes sure the reader returns an object
    with empty values instead of crashing.
    """
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_empty_dataset.xpt"
    )
    reader = DatasetXPTMetadataReader(
        test_dataset_path, file_name="test_empty_dataset.xpt"
    )
    assert reader.read() == {
        "variable_labels": [],
        "variable_names": [],
        "variable_formats": [],
        "variable_name_to_label_map": {},
        "variable_name_to_data_type_map": {},
        "variable_name_to_size_map": {},
        "number_of_variables": 0,
        "dataset_label": "",
        "dataset_length": 0,
        "first_record": {},
        "dataset_name": "",
        "dataset_modification_date": "",
    }


def _create_win1252_xpt(tmp_path):
    """Create a minimal synthetic SAS v5 XPT containing Windows-1252 bytes."""
    xpt_path = tmp_path / "ae.xpt"
    df = pd.DataFrame(
        {
            "STUDYID": ["SYNTH-001", "SYNTH-001", "SYNTH-001"],
            "DOMAIN": ["AE", "AE", "AE"],
            "AETERM": ["Headache", "Dose 5 _g/mL", "Patient_s note"],
        }
    )
    pyreadstat.write_xport(
        df,
        str(xpt_path),
        table_name="AE",
        file_label="Adverse Events",
        file_format_version=5,
    )
    raw = xpt_path.read_bytes()
    patched = raw.replace(b"5 _g/mL", b"5 \xb5g/mL").replace(
        b"Patient_s", b"Patient\x92s"
    )
    assert patched != raw
    xpt_path.write_bytes(patched)
    return xpt_path


@pytest.mark.parametrize(
    "input_encoding,expected",
    [
        ("latin-1", "ISO-8859-1"),
        ("latin1", "ISO-8859-1"),
        ("latin_1", "ISO-8859-1"),
        ("ISO-8859-1", "ISO-8859-1"),
        ("iso-8859-15", "ISO-8859-15"),
        ("utf_8", "utf-8"),
        ("utf8", "utf-8"),
        ("windows_1252", "cp1252"),
        ("windows-1252", "cp1252"),
        ("cp1252", "cp1252"),
        ("", "utf-8"),
        ("nonexistent-encoding-xyz", "nonexistent-encoding-xyz"),
    ],
)
def test_normalize_pyreadstat_encoding(input_encoding, expected):
    assert normalize_pyreadstat_encoding(input_encoding) == expected


@pytest.mark.parametrize("encoding", ["latin-1", "latin1", "ISO-8859-1", "cp1252"])
def test_read_metadata_with_encoding_aliases(tmp_path, encoding):
    xpt_path = _create_win1252_xpt(tmp_path)
    reader = DatasetXPTMetadataReader(
        str(xpt_path), file_name="ae.xpt", encoding=encoding
    )
    metadata = reader.read()
    assert metadata["dataset_name"] == "AE"
    assert metadata["dataset_length"] == 3
    assert metadata["number_of_variables"] == 3


def test_read_metadata_estimate_length_with_latin1_alias(tmp_path):
    xpt_path = _create_win1252_xpt(tmp_path)
    with patch.dict(os.environ, {"DATASET_SIZE_THRESHOLD": "1"}):
        reader = DatasetXPTMetadataReader(
            str(xpt_path), file_name="ae.xpt", encoding="latin-1"
        )
        metadata = reader.read()
        assert metadata["dataset_name"] == "AE"
        assert metadata["number_of_variables"] == 3


def test_read_metadata_raises_invalid_dataset_format_on_encoding_error(tmp_path):
    xpt_path = _create_win1252_xpt(tmp_path)
    reader = DatasetXPTMetadataReader(
        str(xpt_path), file_name="ae.xpt", encoding="utf-8"
    )
    with pytest.raises(InvalidDatasetFormat) as exc_info:
        reader.read()
    msg = str(exc_info.value)
    assert "ae.xpt" in msg
    assert "utf-8" in msg
    assert "-e" in msg
