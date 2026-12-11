"""Behind the numbers: what lies behind high absence in a sector or size class?
(sub-questions 4 and 5)

Yearly survey (86009NED): how often and how long people are absent, whether it is
work-related, and the complaints behind it, each with a 95% interval, compared with the
national value. A difference only counts as real when the whole interval lies above or
below the national value.

Top to bottom: three tiles answer the page's question (more people absent, longer
absences, more work-related?); a chart shows every percentage that differs, per topic;
a bar shows how long the latest absence lasted against national; then one topic at a
time with its intervals. CBS names the measures in Dutch; MEASURES gives the English
name shown (the table keeps the original too).
"""
import pandas as pd
import streamlit as st

import charts
import common
import data

# Short English names for the survey's (Dutch) topic groups, in a reading order
TOPICS = {
    "Werknemers": "Share of employees absent",
    "Werknemers met verzuim in afgelopen jaar": "How often and how long",
    "Werknemers met verzuim in afgelopen jaar / Duur meest recente verzuimgeval":
        "Duration of the latest absence",
    "Werknemers met verzuim in afgelopen jaar / Recentste ziekteverzuim werkgerelateerd":
        "Was the latest absence work-related?",
    "Werknemers met werkgerelateerd verzuim / Reden werkgerelateerd verzuim (va. 2022)":
        "Reason for work-related absence (from 2022)",
    "Werknemers met werkgerelateerd verzuim / Reden werkgerelateerd verzuim (tot 2022)":
        "Reason for work-related absence (until 2022)",
    "Werknemers met verzuim in afgelopen jaar / Klacht meest recente verzuim (va. 2022)":
        "Complaint behind the latest absence (from 2022)",
    "Werknemers met verzuim in afgelopen jaar / Klacht meest recente verzuim (tot 2022)":
        "Complaint behind the latest absence (until 2022)",
    "Werknemers met verzuim in afgelopen jaar / Vrouwenklachten recentste verzuim":
        "Women's complaints (latest absence)",
}

# English names for the survey's (Dutch) measures; a name not listed is shown as is
MEASURES = {
    "Aandeel werknemers die hebben verzuimd": "Share of employees who were absent",
    "Aantal keer verzuimd": "Times absent (per absentee)",
    "Aantal werkdagen meest recente verzuim": "Working days of the latest absence",
    "Aantal werkdagen verzuimd": "Working days absent in the year",
    "1 tot 5 werkdagen": "1 to 5 working days",
    "5 tot 20 werkdagen": "5 to 20 working days",
    "20 tot 210 werkdagen": "20 to 210 working days",
    "210 werkdagen of meer": "210 working days or more",
    "Ja, hoofdzakelijk gevolg van mijn werk": "Yes, mainly caused by work",
    "Ja, voor een deel gevolg van mijn werk": "Yes, partly caused by work",
    "Nee, geen gevolg van mijn werk": "No, not caused by work",
    "Weet niet": "Don't know",
    # reason for work-related absence (from 2022, until 2022)
    "Andere reden": "Other reason",
    "Arbeidsongeval of ongeluk": "Accident at work",
    "Besmetting op het werk": "Infection at work",
    "Emotioneel te zwaar werk": "Emotionally too demanding work",
    "Emotioneel te zwaar": "Emotionally too demanding",
    "Gevaarlijk werk, bedrijfsongeval": "Dangerous work, accident at work",
    "Gevaarlijke stoffen": "Hazardous substances",
    "Lang achter de computer werken": "Long hours at a computer",
    "Lang dezelfde bewegingen doen": "Repeating the same movements for long",
    "Langdurig dezelfde handeling of pc-werk": "Repetitive tasks or computer work",
    "Lichamelijk te zwaar werk": "Physically too demanding work",
    "Lichamelijk te zwaar": "Physically too demanding",
    "Problemen met collega of ondergeschikte": "Problems with a colleague or subordinate",
    "Problemen met klanten": "Problems with customers",
    "Problemen met leiding, werkgever": "Problems with management or employer",
    "Ruzie, conflict, ongewenst gedrag": "Quarrel, conflict, harassment",
    "Slechte fysieke werkomstandigheden": "Poor physical working conditions",
    "Te hoge werkdruk": "Workload too high",
    "Te moeilijk werk": "Work too difficult",
    "Werkdruk, werkstress": "Workload, work stress",
    # complaint behind the latest absence (from 2022, until 2022)
    "Buik, maag of darmen": "Abdomen, stomach or bowels",
    "Conflict op het werk": "Conflict at work",
    "Griep, verkoudheid of ander virus": "Flu, cold or other virus",
    "Griep of verkoudheid": "Flu or cold",
    "Hart- en vaatstelsel": "Heart and blood vessels",
    "Heup, benen, knieën, voeten": "Hips, legs, knees, feet",
    "Hoofdpijn": "Headache",
    "Huid": "Skin",
    "Klachten in verband met zwangerschap": "Pregnancy-related complaints",
    "Luchtwegen": "Airways",
    "Nek, schouders, armen, polsen, handen": "Neck, shoulders, arms, wrists, hands",
    "Oren of ogen": "Ears or eyes",
    "Overige klachten": "Other complaints",
    "Psychisch, overspannenheid, burn-out": "Mental: overstrain, burn-out",
    "Rug": "Back",
    "Vermoeidheid of concentratieproblemen": "Fatigue or concentration problems",
    # women's complaints (% of women)
    "Menstruatie- of overgangsklachten": "Menstrual or menopausal complaints",
    "Menstruatieklachten": "Menstrual complaints",
    "Overgangsklachten": "Menopausal complaints",
    "Zwangerschapsklachten": "Pregnancy complaints",
}

# The measures behind the three tiles, and the duration bands from short to long
SHARE_ABSENT = "Aandeel werknemers die hebben verzuimd"
LATEST_DAYS = "Aantal werkdagen meest recente verzuim"
WORK_MAINLY = "Ja, hoofdzakelijk gevolg van mijn werk"
WORK_PARTLY = "Ja, voor een deel gevolg van mijn werk"
DURATION = "Werknemers met verzuim in afgelopen jaar / Duur meest recente verzuimgeval"
BANDS = ["1 tot 5 werkdagen", "5 tot 20 werkdagen", "20 tot 210 werkdagen",
         "210 werkdagen of meer"]


def side(r) -> str:
    """'higher', 'lower' or 'within margin': where a measure lies against national."""
    if not r.differs_from_national:
        return "within margin"
    return "higher" if r.direction == "above" else "lower"


def tile(col, question: str, value: float, national: float, verdict: str, fmt: str,
         help: str) -> None:
    """One answer as a metric: the value, its gap to national and the verdict. Red for
    more absence than national; grey when the difference is within the margin."""
    col.metric(question, fmt.format(value),
               delta=f"{value - national:+.1f} vs national {fmt.format(national)} · {verdict}",
               delta_color="off" if verdict == "within margin" else "inverse",
               help=help, border=True)


st.title("Behind the numbers")
st.markdown("What lies behind absence in a sector or size class: more people absent, "
            "longer absences, or more work-related absence? (CBS survey, yearly)")
t = common.load(["gold_absence_profile"])
df = data.final_only(t["gold_absence_profile"], st.session_state.get("final_only", False))
common.stop_if_empty(df)
common.freshness_line(df.assign(period_label=df["year"].astype(str)), "CBS 86009NED")

f1, f2, f3 = st.columns([1, 2, 1])
kind = f1.segmented_control("Look at", ["Sector", "Size class"], default="Sector") or "Sector"
if kind == "Sector":
    groups = df[df["sbi_level"] == "section"]
    groups = groups.assign(group=groups["sbi_code"] + " " + groups["sector_name"])
else:
    groups = df[(df["member_type"] == "size") & ~df["size_is_aggregate"].fillna(False).astype(bool)]
    groups = groups.sort_values("lower_bound")
    groups = groups.assign(group=groups["size_range"] + " employees")
names = list(dict.fromkeys(groups["group"]))
default = names.index(next((n for n in names if n.startswith("Q ")), names[0]))
pick = f2.selectbox(kind, names, index=default)
years = sorted(df["year"].unique(), reverse=True)
year = f3.selectbox("Year", years)

rows = groups[(groups["group"] == pick) & (groups["year"] == year)].dropna(subset=["value"])
if rows.empty:
    st.info("No survey figures for this choice.")
    st.stop()
rows = rows.assign(measure=rows["measure_title"].map(lambda m: MEASURES.get(m, m)),
                   topic=rows["topic_group"].map(lambda g: TOPICS.get(g, g)))
by_title = {r.measure_title: r for r in rows.itertuples()}

# --- the page's question in three answers
st.subheader(f"{pick}, {year}")
c1, c2, c3 = st.columns(3)
interval = "95% interval {:.1f} – {:.1f}. "
if (r := by_title.get(SHARE_ABSENT)) is not None:
    tile(c1, "More people absent?", r.value, r.national_value, side(r), "{:.1f}%",
         interval.format(r.lower_95, r.upper_95) + "Employees absent at least once in the year.")
if (r := by_title.get(LATEST_DAYS)) is not None:
    tile(c2, "Longer absences?", r.value, r.national_value, side(r), "{:.1f} days",
         interval.format(r.lower_95, r.upper_95) + "Working days the latest absence lasted, "
         "for employees who were absent.")
mainly, partly = by_title.get(WORK_MAINLY), by_title.get(WORK_PARTLY)
if mainly is not None and partly is not None:
    sides = {side(mainly), side(partly)}
    tile(c3, "More work-related?", mainly.value + partly.value,
         mainly.national_value + partly.national_value,
         sides.pop() if len(sides) == 1 else "within margin", "{:.1f}%",
         f"Latest absence mainly ({mainly.value:.1f}%) or partly ({partly.value:.1f}%) caused "
         "by work. The sum has no interval of its own, so the verdict comes from the two "
         "parts: higher or lower only when both differ the same way.")

differs = rows[rows["differs_from_national"].astype(bool)]
compared, by_chance = data.chance_differences(rows)
if compared:
    st.markdown(f"**{len(differs)} of {compared} measures** differ from national beyond the "
                f"margin of error; about {by_chance:.0f} would by chance alone, so several "
                "pointing the same way weigh more than one.")

# --- every percentage that differs, per topic
pct = differs[differs["unit"].isin(["%", "% vrouwen"])]
if not pct.empty:
    st.subheader("What differs from national")
    order = [TOPICS[g] for g in TOPICS if g in set(pct["topic_group"])]
    st.altair_chart(charts.differences(pct, "measure", "topic", order), width="stretch",
                    theme=None)
    st.caption("Red: more than nationally, blue: less. Each topic is a share of a different "
               "group (all employees, absentees, work-related absentees, women), so compare "
               "bars within a topic. Averages (times, days) are under *Per topic*.")

# --- how long the latest absence lasted, against national
dur = rows[(rows["topic_group"] == DURATION) & rows["measure_title"].isin(BANDS)]
if len(dur) == len(BANDS):
    st.subheader("How long the latest absence lasted")
    both = pd.concat([dur.assign(row=pick), dur.assign(row="National", value=dur["national_value"])])
    order = [MEASURES[b] for b in BANDS]
    st.altair_chart(charts.duration_bars(both, "row", "measure", "value", order,
                                         note="% of employees with absence in the year, by how "
                                              "long their latest absence lasted."),
                    width="stretch", theme=None)
    real = [f"{r.measure.lower()} ({r.value:.1f}% vs {r.national_value:.1f}%)"
            for r in dur.itertuples() if r.differs_from_national]
    st.caption(("Beyond the margin of error: " + "; ".join(real) + ". " if real else
                "No band differs from national beyond the margin of error. ")
               + "Long absences weigh most for income protection.")

# --- one topic at a time, each measure with its interval
st.subheader("Per topic")
available = [g for g in TOPICS if g in set(rows["topic_group"])]
topic = st.selectbox("Topic", available, format_func=TOPICS.get)
tr = rows[rows["topic_group"] == topic].sort_values("value", ascending=False)
if set(tr["unit"]) != {"%"}:
    # different units (number of times, number of days): one figure each, not one axis
    cols = st.columns(len(tr))
    for col, r in zip(cols, tr.itertuples()):
        col.metric(r.measure, f"{r.value:.1f}",
                   delta=f"{r.diff_from_national:+.1f} vs national ({r.national_value:.1f})",
                   delta_color="inverse",
                   help=f"95% interval {r.lower_95:.1f} - {r.upper_95:.1f} ({r.unit}). "
                        + ("Differs from national." if r.differs_from_national
                           else "Within the margin of error."))
else:
    st.altair_chart(charts.intervals(tr, "measure", "Measure", "% of employees"),
                    width="stretch", theme=None)
    st.caption("Dot = estimate, line = 95% interval, dark tick = national value. Blue: the "
               "whole interval lies above or below the national value.")

common.table_view(rows[["topic", "measure", "measure_title", "unit", "value", "lower_95",
                        "upper_95", "national_value", "differs_from_national", "direction",
                        "rank_in_topic"]].sort_values(["topic", "rank_in_topic"]),
                  "gold_absence_profile",
                  extra={"topic": "The survey topic, in English (topic_group is CBS's Dutch name)",
                         "measure": "The measure, in English (measure_title is CBS's Dutch name)"})
