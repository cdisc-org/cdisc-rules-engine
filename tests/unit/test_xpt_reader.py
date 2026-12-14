import os

import pandas as pd
import pyreadstat
import pytest

from cdisc_rules_engine.services.data_readers.xpt_reader import XPTReader
from cdisc_rules_engine.exceptions import (
    InvalidDatasetFormat,
    UnsupportedXptFormatError,
)


def test_read():
    test_dataset_path: str = (
        f"{os.path.dirname(__file__)}/../resources/test_dataset.xpt"
    )
    with open(test_dataset_path, "rb") as f:
        data = f.read()

    reader = XPTReader()
    dataframe = reader.read(data)
    for value in dataframe["EXDOSE"]:
        """
        Verify that the rounding of incredibly small values to 0 is applied.
        """
        assert value == 0 or abs(value) > 10**-16


def test_read_xpt_v5_no_error():
    """Verify that an XPT v5 file can be read without errors."""
    test_dataset_path: str = os.path.join(
        os.path.dirname(__file__), "..", "resources", "test_dataset.xpt"
    )
    with open(test_dataset_path, "rb") as f:
        data = f.read()

    reader = XPTReader()
    df = reader.read(data)
    assert not df.empty


def test_read_xpt_v8_unsupported_error():
    """Verify that XPT v8 format raises UnsupportedXptFormatError."""
    test_dataset_path: str = os.path.join(
        os.path.dirname(__file__), "..", "resources", "test_dataset_sas_v8.xpt"
    )
    with open(test_dataset_path, "rb") as f:
        data = f.read()

    reader = XPTReader()
    expected_msg = (
        "Unsupported XPT (SAS Transport) format. Only Transport v5 is supported."
    )
    with pytest.raises(UnsupportedXptFormatError) as exc_info:
        reader.read(data)

    assert expected_msg in str(exc_info.value)


def _create_win1252_xpt(tmp_path):
    xpt_path = tmp_path / "ae.xpt"
    df = pd.DataFrame(
        {
            "STUDYID": ["SYNTH-001", "SYNTH-001"],
            "AETERM": ["Dose 5 _g/mL", "Patient_s note"],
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


def test_read_xpt_win1252_roundtrip(tmp_path):
    xpt_path = _create_win1252_xpt(tmp_path)
    reader = XPTReader(encoding="cp1252")
    dataset = reader.from_file(str(xpt_path))
    values = list(dataset.data["AETERM"])
    assert "Dose 5 µg/mL" in values
    assert "Patient\u2019s note" in values


def test_read_xpt_encoding_error_raises_invalid_dataset_format(tmp_path):
    xpt_path = _create_win1252_xpt(tmp_path)
    reader = XPTReader(encoding="utf-8")
    with pytest.raises(InvalidDatasetFormat) as exc_info:
        reader.from_file(str(xpt_path))
    assert "ae.xpt" in str(exc_info.value)
    assert "-e" in str(exc_info.value)


def test_to_parquet_encoding_error_raises_invalid_dataset_format(tmp_path):
    xpt_path = _create_win1252_xpt(tmp_path)
    reader = XPTReader(encoding="utf-8")
    with pytest.raises(InvalidDatasetFormat) as exc_info:
        reader.to_parquet(str(xpt_path))
    assert "ae.xpt" in str(exc_info.value)
    assert "-e" in str(exc_info.value)
