import codecs
import os
import pyreadstat

from cdisc_rules_engine.services import logger
from cdisc_rules_engine.config import config
from cdisc_rules_engine.exceptions.custom_exceptions import InvalidDatasetFormat
from cdisc_rules_engine.services.adam_variable_reader import AdamVariableReader
from cdisc_rules_engine.constants import DEFAULT_ENCODING


def normalize_pyreadstat_encoding(encoding: str) -> str:
    """
    Normalize Python encoding names/aliases to iconv-compatible names expected
    by pyreadstat/ReadStat (e.g. 'latin-1' -> 'ISO-8859-1', 'utf_8' -> 'utf-8',
    'windows_1252' -> 'cp1252').
    """
    if not encoding:
        return DEFAULT_ENCODING
    try:
        canonical = codecs.lookup(encoding).name
    except LookupError:
        return encoding
    if canonical.startswith("iso8859-"):
        return "ISO-8859-" + canonical[len("iso8859-") :]
    return canonical


class DatasetXPTMetadataReader:
    """
    Responsibility of the class is to read metadata
    from .xpt file.
    """

    # TODO. Maybe in future it is worth having multiple constructors
    #  like from_bytes, from_file etc. But now there is no immediate need for that.
    def __init__(
        self, file_path: str, file_name: str, encoding: str = DEFAULT_ENCODING, **kwargs
    ):
        file_size = os.path.getsize(file_path)
        if file_size > config.get_dataset_size_threshold():
            self._estimate_dataset_length = True
            self.row_limit = 1
        else:
            self._estimate_dataset_length = False
            self.row_limit = 0
        self._metadata_container = {}
        self._first_record = None
        self._dataset_name = file_name.split(".")[0].upper()
        self._file_path = file_path
        self.encoding = encoding

    def read(self) -> dict:
        """
        Extracts metadata from binary contents of .xpt file.
        """
        if os.path.getsize(self._file_path) == 0:
            return {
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

        encoding = self.encoding or DEFAULT_ENCODING
        readstat_encoding = normalize_pyreadstat_encoding(encoding)
        try:
            dataset, metadata = pyreadstat.read_xport(
                self._file_path, encoding=readstat_encoding, row_limit=self.row_limit
            )
        except (pyreadstat.ReadstatError, UnicodeDecodeError) as exc:
            error_msg = (
                f"Failed to read XPT file '{self._file_path}' with '{encoding}' "
                f"encoding (resolved as '{readstat_encoding}'): {exc}. "
                f"Please verify the file format or specify the correct encoding "
                f"using the -e flag (e.g., -e cp1252 or -e latin-1)."
            )
            logger.error(error_msg)
            raise InvalidDatasetFormat(error_msg) from exc

        self._first_record = self._extract_first_record(dataset)
        self._metadata_container = {
            "variable_labels": list(metadata.column_labels),
            "variable_names": list(metadata.column_names),
            "variable_formats": [
                "" if (data_type == "NULL" or data_type is None) else data_type
                for data_type in metadata.original_variable_types.values()
            ],
            "variable_name_to_label_map": metadata.column_names_to_labels,
            "variable_name_to_data_type_map": metadata.readstat_variable_types,
            "variable_name_to_size_map": metadata.variable_storage_width,
            "number_of_variables": metadata.number_columns,
            "dataset_label": metadata.file_label,
            "dataset_length": metadata.number_rows,
            "first_record": self._first_record,
            "dataset_name": self._dataset_name,
            "dataset_modification_date": metadata.modification_time.isoformat(),
        }

        if self._estimate_dataset_length:
            try:
                dataset_length: int = self._calculate_dataset_length()
            except ValueError:
                dataset_length = 0
            self._metadata_container["dataset_length"] = dataset_length
        self._convert_variable_types()
        self._metadata_container["adam_info"] = self._extract_adam_info(
            self._metadata_container["variable_names"]
        )
        logger.info(f"Extracted dataset metadata. metadata={self._metadata_container}")
        return self._metadata_container

    def _extract_first_record(self, df):
        encoding = self.encoding or DEFAULT_ENCODING
        try:
            return {
                name: (
                    value.decode(encoding) if isinstance(value, bytes) else str(value)
                )
                for name, value in df.iloc[0].items()
            }
        except IndexError:
            pass
        return None

    def _calculate_dataset_length(self):
        encoding = normalize_pyreadstat_encoding(self.encoding or DEFAULT_ENCODING)
        _, meta = pyreadstat.read_xport(
            self._file_path, encoding=encoding, metadataonly=True
        )
        row_size = sum(meta.variable_storage_width.values())
        total_size = os.path.getsize(self._file_path)
        start = self._read_header(self._file_path)
        remainder = (total_size - start) % row_size
        estimated_rows = (total_size - start - remainder) // row_size
        if row_size < 80:
            padding = self._count_trailing_padding(self._file_path, row_size)
            return (total_size - start - padding) // row_size
        return estimated_rows

    def _count_trailing_padding(self, file_path, row_size):
        """
        reads the file from the end in chunks of 80 bytes and counts the total number of trailing padding bytes
        """
        padding_size = 0
        with open(file_path, "rb") as file:
            file.seek(0, os.SEEK_END)
            file_size = file.tell()
            file.seek(file_size - 1)

            while file.tell() > 0:
                byte = file.read(1)
                if byte == b" ":
                    padding_size += 1
                    if file.tell() == 1:
                        break
                    file.seek(file.tell() - 2)
                else:
                    break
        return padding_size

    def _read_header(self, file_path):
        """
        read the header of the file to find the start of the data section in 10kb chunks
        """
        marker = b"HEADER RECORD*******OBS     HEADER RECORD!!!!!!!000000000000000000000000000000"
        chunk_size = 1024
        read_header = b""
        padding_chars = (b"\x00", b" ")
        with open(file_path, "rb") as file:
            while True:
                chunk = file.read(chunk_size)
                if not chunk:
                    break
                read_header += chunk
                position = read_header.find(marker)
                if position != -1:
                    data_start = position + len(marker)
                    for i in range(data_start, len(read_header)):
                        if read_header[i : i + 1] not in padding_chars:
                            return i
        raise ValueError("End descriptor not found in the file header.")

    def _convert_variable_types(self):
        """
        Converts variable types to the format that
        rule authors use.
        """
        rule_author_type_map: dict = {
            "string": "Char",
            "double": "Num",
            "Character": "Char",
            "Numeric": "Num",
        }
        for key, value in self._metadata_container[
            "variable_name_to_data_type_map"
        ].items():
            self._metadata_container["variable_name_to_data_type_map"][key] = (
                rule_author_type_map[value]
            )

    def _extract_adam_info(self, variable_names):
        ad = AdamVariableReader()
        adam_columns = ad.extract_columns(variable_names)
        for column in adam_columns:
            ad.check_y(column)
            ad.check_w(column)
            ad.check_xx_zz(column)
        adam_info_dict = {
            "categorization_scheme": ad.categorization_scheme,
            "w_indexes": ad.w_indexes,
            "period": ad.period,
            "selection_algorithm": ad.selection_algorithm,
        }
        return adam_info_dict
