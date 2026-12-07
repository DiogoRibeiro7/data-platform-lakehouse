"""The v1 analytical model definitions of the research archive, frozen, and their units.

Every v1 catalogue manifest is checked against the registered model definitions: its families,
tables, column names, types, units and grain must match them exactly
(:func:`data_platform_lakehouse.archive.catalogue.parse_manifest`). These are the definitions
every published v1 catalogue was checked against, written out as literals so the archive keeps
every v1 manifest readable without the curation and serving code that built them. They describe
supported tables, not deployed availability. The ``data_platform_lakehouse.archive`` package
registers them, through a loader, before the first lookup.

Pipelines that produce v1 tables must match this table; it never changes for an existing model
version.
"""

from __future__ import annotations

from data_platform_lakehouse.archive.registry import Definition as Definition
from data_platform_lakehouse.archive.registry import register_definitions

DEFINITIONS = {
    item.dataset_id: item
    for item in (
        Definition(
            dataset_id="gdp-resilience.country_economy_year",
            layer="gold",
            description=(
                "GDP, population, real GDP per capita, growth, sector shares and concentration"
            ),
            columns=(
                ("country_iso3", "VARCHAR"),
                ("year", "INTEGER"),
                ("nominal_gdp_usd", "DOUBLE"),
                ("gdp_ppp_intl_dollars", "DOUBLE"),
                ("real_gdp_2015_usd", "DOUBLE"),
                ("population", "DOUBLE"),
                ("agriculture_pct_gdp", "DOUBLE"),
                ("industry_pct_gdp", "DOUBLE"),
                ("manufacturing_pct_gdp", "DOUBLE"),
                ("services_pct_gdp", "DOUBLE"),
                ("indicators_observed", "BIGINT"),
                ("indicators_explicit_null", "BIGINT"),
                ("indicators_absent", "BIGINT"),
                ("real_gdp_presence", "VARCHAR"),
                ("population_presence", "VARCHAR"),
                ("nominal_gdp_per_capita_usd", "DOUBLE"),
                ("gdp_ppp_per_capita_intl_dollars", "DOUBLE"),
                ("real_gdp_per_capita_2015_usd", "DOUBLE"),
                ("nonmanufacturing_industry_pct_gdp", "DOUBLE"),
                ("sector_sum_pct_gdp", "DOUBLE"),
                ("unallocated_pct_gdp", "DOUBLE"),
                ("hhi_three_broad_sectors", "DOUBLE"),
                ("hhi_four_sectors", "DOUBLE"),
                ("effective_three_sectors", "DOUBLE"),
                ("effective_four_sectors", "DOUBLE"),
                ("real_gdp_yoy_pct", "DOUBLE"),
                ("real_gdp_per_capita_yoy_pct", "DOUBLE"),
                ("vintage_sha256", "VARCHAR"),
            ),
            grain=("country_iso3", "year"),
            year_column="year",
            geography_column="country_iso3",
            sources=("world-bank-wdi-gdp-resilience-2026-11-26",),
            postgres_relation="dpl_gdp_v1.country_economy_year",
        ),
        Definition(
            dataset_id="gdp-resilience.country_wealth_year",
            layer="gold",
            description=(
                "Real chained wealth per capita, capital components and GDP growth comparison"
            ),
            columns=(
                ("country_iso3", "VARCHAR"),
                ("year", "INTEGER"),
                ("real_wealth_pc_chained_2019_usd", "DOUBLE"),
                ("produced_capital_pc", "DOUBLE"),
                ("human_capital_pc", "DOUBLE"),
                ("renewable_natural_capital_pc", "DOUBLE"),
                ("nonrenewable_natural_capital_pc", "DOUBLE"),
                ("foreign_assets_pc", "DOUBLE"),
                ("foreign_liabilities_pc", "DOUBLE"),
                ("wealth_presence", "VARCHAR"),
                ("indicators_observed", "BIGINT"),
                ("indicators_explicit_null", "BIGINT"),
                ("indicators_absent", "BIGINT"),
                ("wealth_unit", "VARCHAR"),
                ("real_gdp_per_capita_2015_usd", "DOUBLE"),
                ("real_gdp_per_capita_yoy_pct", "DOUBLE"),
                ("real_wealth_per_capita_yoy_pct", "DOUBLE"),
                ("bulgaria_1996_baseline_flag", "BOOLEAN"),
                ("vintage_sha256", "VARCHAR"),
            ),
            grain=("country_iso3", "year"),
            year_column="year",
            geography_column="country_iso3",
            sources=(
                "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                "world-bank-wdi-gdp-resilience-2026-11-26",
            ),
            postgres_relation="dpl_gdp_v1.country_wealth_year",
        ),
        Definition(
            dataset_id="gdp-resilience.eurostat_sector_year",
            layer="gold",
            description=(
                "European industry gross value added, hours worked, sector shares and productivity"
            ),
            columns=(
                ("level", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("sector", "VARCHAR"),
                ("nominal_gva_million_eur", "DOUBLE"),
                ("real_gva_clv2020_million_eur", "DOUBLE"),
                ("nominal_presence", "VARCHAR"),
                ("real_presence", "VARCHAR"),
                ("nominal_flag", "VARCHAR"),
                ("real_flag", "VARCHAR"),
                ("total_nominal_gva_million_eur", "DOUBLE"),
                ("partition_member", "BOOLEAN"),
                ("hours_thousand", "DOUBLE"),
                ("hours_presence", "VARCHAR"),
                ("hours_flag", "VARCHAR"),
                ("gva_share_pct", "DOUBLE"),
                ("real_gva_per_hour_eur", "DOUBLE"),
                ("real_gva_yoy_pct", "DOUBLE"),
                ("productivity_yoy_pct", "DOUBLE"),
                ("vintage_sha256", "VARCHAR"),
            ),
            grain=("level", "geo", "sector", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-energy-time", "eurostat-services-relative-prices"),
            postgres_relation="dpl_gdp_v1.eurostat_sector_year",
        ),
        Definition(
            dataset_id="gdp-resilience.eurostat_concentration_year",
            layer="gold",
            description=(
                "European industry concentration HHI, effective sectors and reconciliation "
                "residuals"
            ),
            columns=(
                ("level", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("expected_sectors", "INTEGER"),
                ("partition_rows", "BIGINT"),
                ("observed_sectors", "BIGINT"),
                ("reported_total_gva", "DOUBLE"),
                ("observed_sector_sum", "DOUBLE"),
                ("residual_pct_total", "DOUBLE"),
                ("complete_partition", "BOOLEAN"),
                ("hhi", "DOUBLE"),
                ("effective_sectors", "DOUBLE"),
                ("vintage_sha256", "VARCHAR"),
            ),
            grain=("level", "geo", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-energy-time", "eurostat-services-relative-prices"),
            postgres_relation="dpl_gdp_v1.eurostat_concentration_year",
        ),
        Definition(
            dataset_id="gdp-resilience.wdi_observations",
            layer="silver",
            description="World Bank WDI GDP and population indicators",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_id", "VARCHAR"),
                ("indicator", "VARCHAR"),
                ("indicator_name", "VARCHAR"),
                ("country_iso3", "VARCHAR"),
                ("year", "INTEGER"),
                ("unit_code", "VARCHAR"),
                ("source_unit", "VARCHAR"),
                ("status_flag", "VARCHAR"),
                ("source_decimals", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("indicator", "country_iso3", "year"),
            year_column="year",
            geography_column="country_iso3",
            sources=("world-bank-wdi-gdp-resilience-2026-11-26",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="gdp-resilience.cwon_observations",
            layer="silver",
            description="World Bank comprehensive wealth indicators",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_id", "VARCHAR"),
                ("indicator", "VARCHAR"),
                ("indicator_name", "VARCHAR"),
                ("country_iso3", "VARCHAR"),
                ("year", "INTEGER"),
                ("unit_code", "VARCHAR"),
                ("source_unit", "VARCHAR"),
                ("status_flag", "VARCHAR"),
                ("source_decimals", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("indicator", "country_iso3", "year"),
            year_column="year",
            geography_column="country_iso3",
            sources=("world-bank-cwon-2024-gdp-resilience-2026-11-26",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="gdp-resilience.nama_10_a10",
            layer="silver",
            description="Eurostat A10 gross value added observations",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_table", "VARCHAR"),
                ("frequency", "VARCHAR"),
                ("unit_code", "VARCHAR"),
                ("na_item", "VARCHAR"),
                ("nace_r2", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("status_flag", "VARCHAR"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("frequency", "unit_code", "na_item", "nace_r2", "geo", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-energy-time",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="gdp-resilience.nama_10_a10_e",
            layer="silver",
            description="Eurostat A10 employment and hours",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_table", "VARCHAR"),
                ("frequency", "VARCHAR"),
                ("unit_code", "VARCHAR"),
                ("na_item", "VARCHAR"),
                ("nace_r2", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("status_flag", "VARCHAR"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("frequency", "unit_code", "na_item", "nace_r2", "geo", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-energy-time",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="gdp-resilience.nama_10_a64",
            layer="silver",
            description="Eurostat A64 industry national accounts",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_table", "VARCHAR"),
                ("frequency", "VARCHAR"),
                ("unit_code", "VARCHAR"),
                ("na_item", "VARCHAR"),
                ("nace_r2", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("status_flag", "VARCHAR"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("frequency", "unit_code", "na_item", "nace_r2", "geo", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-relative-prices",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="gdp-resilience.nama_10_a64_e",
            layer="silver",
            description="Eurostat A64 employment and hours",
            columns=(
                ("dataset_id", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
                ("source_table", "VARCHAR"),
                ("frequency", "VARCHAR"),
                ("unit_code", "VARCHAR"),
                ("na_item", "VARCHAR"),
                ("nace_r2", "VARCHAR"),
                ("geo", "VARCHAR"),
                ("year", "INTEGER"),
                ("presence", "VARCHAR"),
                ("value", "DOUBLE"),
                ("status_flag", "VARCHAR"),
                ("source_path", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("source_position", "BIGINT"),
            ),
            grain=("frequency", "unit_code", "na_item", "nace_r2", "geo", "year"),
            year_column="year",
            geography_column="geo",
            sources=("eurostat-services-relative-prices",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="ons-pay.observations",
            layer="silver",
            description=(
                "ONS nominal gross median weekly pay, confidence intervals and suppression flags"
            ),
            columns=(
                ("area_code", "VARCHAR"),
                ("area_name", "VARCHAR"),
                ("geography", "VARCHAR"),
                ("reference_date", "DATE"),
                ("pay_year", "INTEGER"),
                ("weekly_pay_gbp", "DOUBLE"),
                ("lci_95_gbp", "DOUBLE"),
                ("uci_95_gbp", "DOUBLE"),
                ("status_code", "VARCHAR"),
                ("notes", "VARCHAR"),
                ("source_sha256", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
            ),
            grain=("area_code", "reference_date"),
            year_column="pay_year",
            geography_column="area_code",
            sources=("ons-gross-median-weekly-pay",),
            postgres_relation=None,
        ),
        Definition(
            dataset_id="ons-pay.geography_year",
            layer="gold",
            description=(
                "Unweighted distributions of area-level weekly pay by geography type; not national "
                "pay"
            ),
            columns=(
                ("geography", "VARCHAR"),
                ("pay_year", "INTEGER"),
                ("areas_total", "BIGINT"),
                ("areas_with_pay", "BIGINT"),
                ("areas_without_pay", "BIGINT"),
                ("min_area_weekly_pay_gbp", "DOUBLE"),
                ("median_area_weekly_pay_gbp", "DOUBLE"),
                ("max_area_weekly_pay_gbp", "DOUBLE"),
                ("source_sha256", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
            ),
            grain=("geography", "pay_year"),
            year_column="pay_year",
            geography_column="geography",
            sources=("ons-gross-median-weekly-pay",),
            postgres_relation="public.ons_pay_geography_year",
        ),
        Definition(
            dataset_id="ons-pay.local_authority_yoy",
            layer="gold",
            description="Local authority nominal weekly pay and adjacent-year percentage changes",
            columns=(
                ("area_code", "VARCHAR"),
                ("area_name", "VARCHAR"),
                ("reference_date", "DATE"),
                ("pay_year", "INTEGER"),
                ("weekly_pay_gbp", "DOUBLE"),
                ("status_code", "VARCHAR"),
                ("previous_year", "INTEGER"),
                ("previous_weekly_pay_gbp", "DOUBLE"),
                ("yoy_nominal_pct", "DOUBLE"),
                ("source_sha256", "VARCHAR"),
                ("registry_commit", "VARCHAR"),
            ),
            grain=("area_code", "pay_year"),
            year_column="pay_year",
            geography_column="area_code",
            sources=("ons-gross-median-weekly-pay",),
            postgres_relation="public.ons_pay_local_authority_yoy",
        ),
    )
}

_UNITS = {
    "nominal_gdp_usd": "current_usd",
    "gdp_ppp_intl_dollars": "current_international_dollar_ppp",
    "real_gdp_2015_usd": "constant_2015_usd",
    "population": "persons",
    "nominal_gdp_per_capita_usd": "current_usd_per_capita",
    "gdp_ppp_per_capita_intl_dollars": "current_international_dollar_ppp_per_capita",
    "real_gdp_per_capita_2015_usd": "constant_2015_usd_per_capita",
    "unallocated_pct_gdp": "percentage_points_of_gdp",
    "residual_pct_total": "percentage_points_of_total_gva",
    "gva_share_pct": "percent_of_nominal_gva",
    "nominal_gva_million_eur": "current_million_eur",
    "total_nominal_gva_million_eur": "current_million_eur",
    "reported_total_gva": "current_million_eur",
    "observed_sector_sum": "current_million_eur",
    "real_gva_clv2020_million_eur": "chain_linked_2020_million_eur",
    "hours_thousand": "thousand_hours",
    "real_gva_per_hour_eur": "chain_linked_2020_eur_per_hour",
    "source_decimals": "decimal_places",
    "source_position": "zero_based_index",
    "value": "see_unit_code",
    "lci_95_gbp": "nominal_gbp_per_week",
    "uci_95_gbp": "nominal_gbp_per_week",
    "expected_sectors": "count",
    "partition_rows": "count",
    "observed_sectors": "count",
}


def unit(name: str) -> str | None:
    """Describe units conservatively, without guessing currency or price bases."""
    if name in _UNITS:
        return _UNITS[name]
    if name in ("year", "pay_year", "previous_year"):
        return "calendar_year"
    if name.endswith("_pct_gdp"):
        return "percent_gdp"
    if name.endswith("_yoy_pct") or name == "yoy_nominal_pct":
        return "percent_change"
    if name.startswith("hhi"):
        return "dimensionless"
    if name.startswith("effective_"):
        return "effective_sector_count"
    if name.endswith("_pc") or name == "real_wealth_pc_chained_2019_usd":
        return "real_chained_2019_usd_per_capita"
    if name.endswith("weekly_pay_gbp") or name.endswith("area_weekly_pay_gbp"):
        return "nominal_gbp_per_week"
    if name.startswith(("indicators_", "areas_")):
        return "count"
    return None


def register() -> None:
    """Register these definitions and their units with the archive registry (idempotent)."""
    register_definitions(DEFINITIONS.values(), unit=unit)
