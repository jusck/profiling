# Snowflake Native Streamlit app: Universal Table & Column Profiler
# Paste this entire script into a Snowsight Streamlit worksheet and RUN

import streamlit as st
import pandas as pd
from datetime import datetime
from snowflake.snowpark.context import get_active_session
from typing import List

st.set_page_config(page_title="Snowflake Data Profiler", layout="wide")
session = get_active_session()

def fq_ident(db: str, schema: str, name: str) -> str:
    return f'"{db}"."{schema}"."{name}"'

@st.cache_data(ttl=120)
def list_databases() -> List[str]:
    try:
        df = session.sql("SHOW DATABASES").to_pandas()
        candidates = [c for c in df.columns if c.lower() in ("name", "database_name")]
        if not candidates:
            candidates = [c for c in df.columns if "name" in c.lower()]
        if not candidates or df.empty:
            raise RuntimeError(f"Unexpected SHOW DATABASES shape: cols={list(df.columns)}, rows={len(df)}")
        name_col = candidates[0]
        return sorted([str(x) for x in df[name_col].tolist() if pd.notna(x)])
    except Exception:
        try:
            df = session.sql(
                "SELECT DATABASE_NAME FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASES WHERE DELETED IS NULL"
            ).to_pandas()
            return sorted(df["DATABASE_NAME"].tolist())
        except Exception:
            cur = session.sql("SELECT CURRENT_DATABASE()").collect()[0][0]
            return [cur] if cur else []

@st.cache_data(ttl=120)
def list_schemas(db: str) -> List[str]:
    q = f"SELECT SCHEMA_NAME FROM \"{db}\".INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME"
    return session.sql(q).to_pandas()["SCHEMA_NAME"].tolist()

@st.cache_data(ttl=120)
def list_objects(db: str, schema: str) -> pd.DataFrame:
    q = f"""
    SELECT TABLE_NAME AS OBJECT_NAME, 'TABLE' AS OBJECT_TYPE
    FROM "{db}".INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = '{schema}'
    UNION ALL
    SELECT TABLE_NAME AS OBJECT_NAME, 'VIEW' AS OBJECT_TYPE
    FROM "{db}".INFORMATION_SCHEMA.VIEWS
    WHERE TABLE_SCHEMA = '{schema}'
    ORDER BY 1
    """
    return session.sql(q).to_pandas()

def get_row_count(db: str, schema: str, obj: str) -> int:
    q = f"SELECT COUNT(*) AS C FROM {fq_ident(db, schema, obj)}"
    return int(session.sql(q).collect()[0][0])

@st.cache_data(ttl=600)
def get_columns(db: str, schema: str, table_name: str) -> pd.DataFrame:
    q = f"""
    SELECT COLUMN_NAME, DATA_TYPE
    FROM "{db}".INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table_name}'
    ORDER BY ORDINAL_POSITION
    """
    return session.sql(q).to_pandas()

def sample_clause(pct: float) -> str:
    pct = max(0.0, min(100.0, float(pct)))
    if pct >= 100.0:
        return ""
    return f" TABLESAMPLE BERNOULLI ({pct}) "

# Column profiling
def profile_column(source_fq: str, col_name: str, total_rows: int) -> dict:
    q_counts = f"SELECT COUNT(DISTINCT {col_name}), COUNT(*) - COUNT({col_name}) FROM {source_fq}"
    r = session.sql(q_counts).collect()[0]
    distinct_cnt, null_cnt = int(r[0]), int(r[1])

    q_minmax = f"SELECT CAST(MIN({col_name}) AS STRING), CAST(MAX({col_name}) AS STRING) FROM {source_fq}"
    r2 = session.sql(q_minmax).collect()[0]
    min_txt, max_txt = r2[0], r2[1]

    q_mode = f"""
    SELECT CAST({col_name} AS STRING) AS V
    FROM {source_fq}
    WHERE {col_name} IS NOT NULL
    GROUP BY V
    ORDER BY COUNT(*) DESC
    LIMIT 1
    """
    mode_rows = session.sql(q_mode).collect()
    mode_txt = mode_rows[0][0] if mode_rows else None

    values_list = None
    if distinct_cnt < 50:
        q_vals = f"SELECT CAST({col_name} AS STRING) FROM {source_fq} GROUP BY 1 ORDER BY 1 LIMIT 50"
        vals_df = session.sql(q_vals).to_pandas()
        values_list = ", ".join(["⟂NULL" if pd.isna(x) else str(x) for x in vals_df.iloc[:,0].tolist()])

    patt_expr = f"REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(CAST({col_name} AS STRING), '[A-Z]', 'A'), '[a-z]', 'a'), '[0-9]', '#')"
    q_pat = f"SELECT {patt_expr}, COUNT(*) FROM {source_fq} GROUP BY 1 ORDER BY 2 DESC LIMIT 50"
    patt_df = session.sql(q_pat).to_pandas()
    pattern_list = None
    if len(patt_df) > 0 and len(patt_df) < 50:
        pattern_list = "; ".join([f"{row[0]}X{int(row[1])}" for _, row in patt_df.iterrows()])

    return {
        "NO_OF_ROWS": int(total_rows),
        "NO_OF_UNIQUE": distinct_cnt,
        "NO_OF_NULLS": null_cnt,
        "MIN_VALUE_TEXT": min_txt,
        "MAX_VALUE_TEXT": max_txt,
        "MOST_OCCURRING_VALUE_TEXT": mode_txt,
        "VALUES_LIST_LE50": values_list,
        "PATTERN_LIST_LE50": pattern_list,
    }

# Profile object
def profile_object(src_db, src_schema, obj_name, obj_type, do_stage, sample_pct, temp_db, temp_schema):
    base_fq = fq_ident(src_db, src_schema, obj_name)
    if sample_pct < 100.0:
        source_fq = f"(SELECT * FROM {base_fq}{sample_clause(sample_pct)})"
    else:
        source_fq = base_fq
    total_rows = int(session.sql(f"SELECT COUNT(*) FROM {source_fq}").collect()[0][0])

    cols_df = get_columns(src_db, src_schema, obj_name)
    rows = []
    for _, crow in cols_df.iterrows():
        col = crow["COLUMN_NAME"]
        stats = profile_column(source_fq, f'"{col}"', total_rows)
        rows.append({
            "TABLE_OR_VIEW": obj_name,
            "OBJECT_TYPE": obj_type,
            "COLUMN_NAME": col,
            **stats
        })
    return rows

# Sidebar
with st.sidebar:
    st.header("Select Source")
    if "prev_db" not in st.session_state:
        st.session_state.prev_db = None
    if "prev_schema" not in st.session_state:
        st.session_state.prev_schema = None
    if "obj_selected" not in st.session_state:
        st.session_state.obj_selected = []

    dbs = list_databases()
    sel_db = st.selectbox("Database", dbs, key="db_select")
    schemas = list_schemas(sel_db) if sel_db else []
    sel_schema = st.selectbox("Schema", schemas, key="schema_select")

    if sel_db != st.session_state.prev_db or sel_schema != st.session_state.prev_schema:
        st.session_state.obj_selected = []
        st.session_state.counts_df = None
        st.session_state.prev_db = sel_db
        st.session_state.prev_schema = sel_schema

    objects_df = list_objects(sel_db, sel_schema) if sel_schema else pd.DataFrame(columns=["OBJECT_NAME","OBJECT_TYPE"])
    all_names = objects_df["OBJECT_NAME"].tolist() if not objects_df.empty else []

    def _select_all():
        st.session_state.obj_selected = all_names
    def _clear_all():
        st.session_state.obj_selected = []

    c1, c2 = st.columns(2)
    with c1:
        st.button("Select All", on_click=_select_all)
    with c2:
        st.button("Clear", on_click=_clear_all)

    st.multiselect("Tables/Views", options=all_names, key="obj_selected")
    st.divider()
    confirm_scan = st.button("1) Confirm & Scan Row Counts", type="primary")

st.title("Universal Data Profiler")

if "counts_df" not in st.session_state:
    st.session_state.counts_df = None

if confirm_scan and sel_db and sel_schema and st.session_state.obj_selected:
    results = []
    with st.spinner("Scanning row counts..."):
        obj_type_map = dict(zip(objects_df.OBJECT_NAME, objects_df.OBJECT_TYPE))
        for name in st.session_state.obj_selected:
            otype = obj_type_map.get(name, "TABLE")
            c = get_row_count(sel_db, sel_schema, name)
            sample_pct = round(min(100.0, 100.0 * (1_000_000.0 / float(c))), 4) if c > 1_000_000 else 100.0
            results.append({
                "OBJECT_NAME": name,
                "OBJECT_TYPE": otype,
                "ROW_COUNT": int(c),
                "STAGE_BEFORE_PROFILING": False,
                "SAMPLE_PERCENT": sample_pct,
            })
    st.session_state.counts_df = pd.DataFrame(results)

if st.session_state.counts_df is not None and not st.session_state.counts_df.empty:
    st.subheader("2) Review & Adjust Staging / Sampling")
    edited = st.data_editor(
        st.session_state.counts_df,
        num_rows="fixed",
        use_container_width=True,
        key="counts_editor",
        column_config={
            "OBJECT_NAME": st.column_config.TextColumn(disabled=True),
            "OBJECT_TYPE": st.column_config.TextColumn(disabled=True),
            "ROW_COUNT": st.column_config.NumberColumn(disabled=True),
            "STAGE_BEFORE_PROFILING": st.column_config.CheckboxColumn(label="Stage?"),
            "SAMPLE_PERCENT": st.column_config.NumberColumn(min_value=0.0, max_value=100.0, step=0.1)
        }
    )
    st.session_state.counts_df = edited.copy()

    allow_staging = st.checkbox("Allow staging (TEMP)", value=True)
    stage_any = bool(edited["STAGE_BEFORE_PROFILING"].any()) and allow_staging
    temp_db = st.session_state.get("temp_db")
    temp_schema = st.session_state.get("temp_schema")

    if stage_any:
        st.info("Staging selected. Choose target location.")
        temp_db = st.selectbox("Temporary Database", list_databases(), key="temp_db")
        temp_schema = st.selectbox("Temporary Schema", list_schemas(temp_db) if temp_db else [], key="temp_schema")

    run_profile = st.button("3) Run Profiling", type="primary")

    if run_profile:
        if stage_any and not (temp_db and temp_schema):
            st.error("Please choose a Temporary Database and Schema for staging.")
        else:
            st.subheader("Profiling Results")
            progress = st.progress(0)
            total = len(edited)
            all_rows = []

            for idx, row in edited.iterrows():
                name = row["OBJECT_NAME"]
                otype = row["OBJECT_TYPE"]
                stage_flag = bool(row["STAGE_BEFORE_PROFILING"])
                sample_pct = float(row["SAMPLE_PERCENT"]) if row["SAMPLE_PERCENT"] is not None else 100.0

                with st.spinner(f"Profiling {name} ({otype})..."):
                    try:
                        rows = profile_object(
                            src_db=sel_db,
                            src_schema=sel_schema,
                            obj_name=name,
                            obj_type=otype,
                            do_stage=stage_flag and allow_staging,
                            sample_pct=sample_pct,
                            temp_db=temp_db if temp_db else sel_db,
                            temp_schema=temp_schema if temp_schema else sel_schema,
                        )
                        all_rows.extend(rows)
                    except Exception as e:
                        msg = str(e)
                        if "Unsupported statement type" in msg or "Stored procedure execution error" in msg:
                            st.warning(f"Staging not supported; retrying {name} without staging. Details: {e}")
                            rows = profile_object(
                                src_db=sel_db,
                                src_schema=sel_schema,
                                obj_name=name,
                                obj_type=otype,
                                do_stage=False,
                                sample_pct=sample_pct,
                                temp_db=sel_db,
                                temp_schema=sel_schema,
                            )
                            all_rows.extend(rows)
                        else:
                            st.warning(f"Failed to profile {name}: {e}")

                progress.progress(int(((idx + 1) / total) * 100))

            if all_rows:
                out_df = pd.DataFrame(all_rows)
                st.dataframe(out_df, use_container_width=True)
                csv_bytes = out_df.to_csv(index=False).encode("utf-8")
                ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
                st.download_button(
                    label="Download results as CSV",
                    data=csv_bytes,
                    file_name=f"profiling_results_{ts}.csv",
                    mime="text/csv",
                )
            else:
                st.info("No results to display.")
else:
    st.info("Select a database, schema, and objects, then click **1) Confirm & Scan Row Counts**.")
