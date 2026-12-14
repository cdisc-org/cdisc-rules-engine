from dataclasses import dataclass
from typing import Union
from cdisc_rules_engine.constants.domains import SUPPLEMENTARY_DOMAINS
from cdisc_rules_engine.models.dataset_metadata import DatasetMetadata


@dataclass
class SDTMDatasetMetadata(DatasetMetadata):
    """
    This class is a container for SDTM dataset metadata
    """

    """
    Examples
| name      | unsplit_name | is_supp | is_split | domain | wildcard_replacement  | rdomain | is_ap | ap_suffix | domain_is_custom | related_domain  | related_domain_is_custom  |
| --------- | ------------ | ------- | -------- | ------ | --------------------- | ------- | ----- | --------- | ---------------- | --------------- | ------------------------- |
| QS        | QS           | False   | False    | QS     | QS                    | None    | False |           | False            |                 |                           |
| QSX       | QS           | False   | True     | QS     | QS                    | None    | False |           | False            |                 |                           |
| QSXX      | QS           | False   | True     | QS     | QS                    | None    | False |           | False            |                 |                           |
| SUPPQS    | SUPPQS       | True    | False    |        |                       | QS      | False |           | False            | QS              |                           |
| SUPPQSX   | SUPPQS       | True    | True     |        |                       | QS      | False |           | False            | QS              |                           |
| SUPPQSXX  | SUPPQS       | True    | True     |        |                       | QS      | False |           | False            | QS              |                           |
| APQS      | APQS         | False   | False    | QS     | QS                    | None    | True  | QS        | False            | QS              |                           |
| APQSX     | APQS         | False   | True     | QS     | QS                    | None    | True  | QS        | False            | QS              |                           |
| APQSXX    | APQS         | False   | True     | QS     | QS                    | None    | True  | QS        | False            | QS              |                           |
| SQAPQS    | SQAPQS       | True    | False    |        |                       | APQS    | False |           | False            | QS              |                           |
| SQAPQSX   | SQAPQS       | True    | True     |        |                       | APQS    | False |           | False            | QS              |                           |
| SQAPQSXX  | SQAPQS       | True    | True     |        |                       | APQS    | False |           | False            |                 |                           |
| RELREC    | RELREC       | False   | False    |        |                       | None    | False |           | False            |                 |                           |
| XX        | XX           | False   | False    | XX     | XX                    | None    | False |           | True             |                 |                           |
| SUPPXX    | SUPPXX       | True    | False    |        |                       | XX      | False |           | False            | XX              | True                      |
| APXX      | APXX         | False   | False    | XX     | XX                    | None    | True  | XX        | False            | XX              | True                      |
| SQAPXX    | SQAPXX       | True    | False    |        |                       | APXX    | False |           | False            | XX              | True                      |
| FA        | FA           | False   | False    | FA     | FA                    | None    | False |           | False            |                 |                           |
| APRELSUB  | APRELSUB     | False   | False    |        | RELSUB                | None    | True  | RELSUB    | False            |                 |                           |
| APRELSPEC | APRELSPEC    | False   | False    |        | RELSPEC               | None    | True  | RELSPEC   | False            |                 |                           |
    """  # noqa: E501 W291

    @property
    def domain(self) -> Union[str, None]:
        return (self.first_record or {}).get("DOMAIN", None)

    @property
    def wildcard_replacement(self) -> Union[str, None]:
        return self.ap_suffix or self.domain or ""

    @property
    def rdomain(self) -> Union[str, None]:
        if not self.is_supp:
            return None
        first_rdomain = (self.first_record or {}).get("RDOMAIN", None)
        if first_rdomain:
            return first_rdomain
        if self.name.startswith("SUPP") and len(self.name) > 4:
            return self.name[4:]
        if self.name.startswith("SQ") and len(self.name) > 2:
            return self.name[2:]
        return None

    @property
    def is_supp(self) -> bool:
        """
        Returns true if name starts with SUPP or SQ
        """
        return self.name.startswith(SUPPLEMENTARY_DOMAINS)

    @property
    def unsplit_name(self) -> str:
        if self.domain:
            return self.domain
        if self.name.startswith("SUPP") and self.rdomain:
            return f"SUPP{self.rdomain}"
        if self.name.startswith("SQ") and self.rdomain:
            return f"SQ{self.rdomain}"
        return self.name

    @property
    def is_split(self) -> bool:
        return self.name != self.unsplit_name

    @property
    def is_ap(self) -> bool:
        """
        Returns true if APID variable exists in first_record for non-supp datasets,
        or if the dataset name starts with AP for non-supp datasets,
        """
        if self.is_supp:
            return False
        first_record = self.first_record or {}
        if "APID" in first_record:
            return True
        return self.name.startswith("AP")

    @property
    def ap_suffix(self) -> str:
        """
        Returns the 2-character suffix (characters 3-4) from AP domains.
        Falls back to the dataset name when there's no DOMAIN variable
        (e.g. APRELSUB, APRELSPEC)
        Returns empty string if not an AP domain or for supp datasets.
        """
        if not self.is_ap:
            return ""
        if self.is_supp:
            return ""
        if isinstance(self.domain, str) and len(self.domain) >= 4:
            return self.domain[2::]
        if (
            isinstance(self.name, str)
            and len(self.name) >= 4
            and self.name.upper().startswith("AP")
        ):
            return self.name[2::]
        return ""
