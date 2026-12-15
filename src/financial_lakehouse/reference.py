"""Reference values shared by the cleaning and data-quality rules (synthetic project data)."""

from __future__ import annotations

FOLIO_COLUMNS = (
    "folio_id",
    "investor_id",
    "amc_id",
    "scheme_id",
    "scheme_name",
    "folio_open_date",
    "holding_mode",
    "nominee_status",
    "status",
)

VALID_HOLDING_MODES = ("SINGLE", "JOINT")
VALID_NOMINEE_STATUS = ("YES", "NO")
VALID_FOLIO_STATUS = ("ACTIVE", "INACTIVE")

VALID_KYC_STATUS = ("VERIFIED", "PENDING", "REJECTED")
VALID_INVESTOR_TYPES = ("INDIVIDUAL", "CORPORATE")
VALID_RISK_PROFILES = ("LOW", "MEDIUM", "HIGH")

SCHEMES = {
    "SCH001": "Equity Growth Fund",
    "SCH002": "Large Cap Fund",
    "SCH003": "Balanced Advantage Fund",
    "SCH004": "Debt Income Fund",
    "SCH005": "ELSS Tax Saver Fund",
}
AMCS = ("BHARAT_GROWTH_AMC", "DECCAN_INVESTMENT_AMC", "INDIA_PRIME_AMC", "SOUTHERN_WEALTH_AMC")

# Every AMC offers the same five schemes in the synthetic data
EXPECTED_AMC_SCHEMES = tuple((amc, scheme_id, name) for amc in AMCS for scheme_id, name in SCHEMES.items())
