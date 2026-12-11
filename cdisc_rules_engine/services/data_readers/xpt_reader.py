from io import BytesIO

import pandas as pd
import pyreadstat
from cdisc_rules_engine.models.dataset import PandasDataset
import tempfile

from cdisc_rules_engine.interfaces import (
    DataReaderInterface,
)
from cdisc_rules_engine.exceptions import UnsupportedXptFormatError


class XPTReader(DataReaderInterface):
    def _read_sas(self, source, **kwargs):
        try:
            return pd.read_sas(source, encoding=self.encoding, **kwargs)
        except StopIteration:
            # 0-row XPT file causes pandas sas_xport reader to raise StopIteration.
            # Use pyreadstat to gracefully extract the 0-row DataFrame with columns intact.
            try:
                if isinstance(source, BytesIO):
                    source.seek(0)
                    df, _ = pyreadstat.read_xport(source, encoding=self.encoding)
                else:
                    df, _ = pyreadstat.read_xport(str(source), encoding=self.encoding)
                return df
            except Exception:
                return pd.DataFrame()
        except ValueError as exc:
            message = str(exc)
            if "Header record is not an XPORT file" in message:
                raise UnsupportedXptFormatError(
                    "Unsupported XPT (SAS Transport) format. Only Transport v5 is supported."
                ) from exc
            raise

    def read(self, data):
        df = self._read_sas(BytesIO(data), format="xport")
        df = self._format_floats(df)
        return df

    def _read_pandas(self, file_path):
        data = self._read_sas(file_path, format="xport")
        return PandasDataset(self._format_floats(data))

    def to_parquet(self, file_path: str) -> tuple[int, str]:
        temp_file = tempfile.NamedTemporaryFile(delete=False, suffix=".parquet")
        dataset = self._read_sas(file_path, chunksize=20000)
        if isinstance(dataset, pd.DataFrame):
            dataset = self._format_floats(dataset)
            dataset.to_parquet(temp_file.name, engine="fastparquet")
            return len(dataset), temp_file.name
        created = False
        num_rows = 0
        for chunk in dataset:
            chunk = self._format_floats(chunk)
            num_rows += len(chunk)
            if not created:
                chunk.to_parquet(temp_file.name, engine="fastparquet")
                created = True
            else:
                chunk.to_parquet(temp_file.name, engine="fastparquet", append=True)
        return num_rows, temp_file.name

    def from_file(self, file_path):
        return self._read_pandas(file_path)

    def _format_floats(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        return dataframe.map(lambda x: round(x, 15) if isinstance(x, float) else x)
