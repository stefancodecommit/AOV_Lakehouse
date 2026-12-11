"""Context: the active BVs and NVs per sector and their median age (KVK; sub-question 6)

KVK has no absence data: this is context, not cause. The CBS business counts per sector
and size band were shown here too until 2026-12-11; they were removed because they added
little. The number of businesses per sector (and the share run by natural persons) is
still in the risk index's tooltip, and gold_business_context in the data dictionary.
"""
import streamlit as st

import charts
import common

st.title("Context")
t = common.load(["gold_kvk_context"])

# --- KVK: active BVs and NVs per section
kvk = t["gold_kvk_context"]
st.subheader("Active BVs and NVs per sector (KVK)")
if kvk.empty:
    st.info("No KVK data yet: load a KVK file and run pipeline/silver/kvk.py and pipeline/gold/build.py.")
else:
    st.caption(f"KVK snapshot of {kvk['snapshot_date'].iloc[0]} · Source: KVK Handelsregister "
               "Open Dataset. Sector from the company's main activity, translated to SBI 2008.")
    k = kvk[kvk["legal_form"] == "all"]
    hidden = k[k["is_suppressed"].astype(bool)]
    k = k[~k["is_suppressed"].astype(bool)]
    known = k[k["sbi2008_section"] != "unknown"]
    known = known.assign(sector=known["sbi2008_section"] + " " + known["sector_name"].fillna(""))
    unknown = k[k["sbi2008_section"] == "unknown"]["active_companies"].sum()
    total = kvk[kvk["legal_form"] == "all"]["active_companies"].sum()
    c1, c2 = st.columns(2)
    with c1:
        st.altair_chart(charts.bars(known, "sector", "active_companies", "Active companies",
                                    note="Active BVs and NVs in the latest KVK file (KVK's "
                                         "open data has no sole traders)."),
                        width="stretch", theme=None)
    with c2:
        st.altair_chart(charts.bars(known, "sector", "median_age_years",
                                    "Median company age (years)", fmt=".1f",
                                    note="Half the companies are younger, half older; from "
                                         "the start date, at KVK's file date."),
                        width="stretch", theme=None)
    st.caption(f"{unknown:,} of {total:,} active companies ({unknown / total:.0%}) have no "
               "single SBI 2008 sector (several main activities, or codes that can't be "
               "translated unambiguously); they are not in the charts. Many companies in "
               "K (financial services) are holding companies.")
    st.caption("Groups of fewer than 10 companies have no numbers (KVK's rule against "
               "recognising individual companies), and neither has a group that would give "
               "one away by subtraction (e.g. NV = all − BV). Sections not shown: "
               + (", ".join(hidden["sbi2008_section"]) if not hidden.empty else "none")
               + ". A median age of fewer than 10 companies is left out too.")
    common.table_view(kvk.sort_values(["legal_form", "active_companies"],
                                      ascending=[True, False]), "gold_kvk_context")
