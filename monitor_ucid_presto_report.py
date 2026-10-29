import argparse
import json
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import ibm_boto3
import requests
from dotenv import load_dotenv
from ibm_botocore.client import Config
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter


LOGGER = logging.getLogger("monitor_ucid_presto_report")
SALESFORCE_ID_PATTERN = re.compile(r"^(00Q|006|00T)[A-Za-z0-9]{12,15}$")
MONITOR_UCID_FIELDS = ("monitor_ucid", "monitorUCID", "monitorUcid__c", "MonitorUCID")
UUI_FIELDS = (
    "UUI",
    "uui",
    "Uui",
    "Opportunity__c",
    "opportunity__c",
    "opportunity_id_c",
    "OpportunityId",
    "opportunityId",
    "Lead__c",
    "lead__c",
    "activity_id_c",
    "WhoId",
    "WhatId",
    "Id",
    "id",
    "SalesforceId",
    "salesforceId",
    "salesforce_id",
)
PRESTO_REPORTS = {
    "lead": ("LEAD_CATALOG", "LEAD_SCHEMA", "LEAD_TABLE", "id"),
    "opportunity": (
        "OPPORTUNITY_CATALOG",
        "OPPORTUNITY_SCHEMA",
        "OPPORTUNITY_TABLE",
        "opportunity_id_c",
    ),
    "task": ("TASK_CATALOG", "TASK_SCHEMA", "TASK_TABLE", "activity_id_c"),
}
COS_READ_WORKERS = 10
PRESTO_QUERY_ID_BATCH_SIZE = 100
REQUEST_TIMEOUT = (15, 120)


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Match COS monitor UCIDs and Salesforce IDs to the configured "
            "Presto Lead, Opportunity, and Task reports."
        )
    )
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=date(2020, 1, 1),
        help="Inclusive COS LastModified start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=date(2025, 12, 31),
        help="Inclusive COS LastModified end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Excel output path. Defaults to temp/monitor_ucid_presto_<timestamp>.xlsx.",
    )
    return parser.parse_args()


def require_environment(*names):
    missing = [name for name in names if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing)}"
        )


def make_cos_client():
    return ibm_boto3.client(
        "s3",
        ibm_api_key_id=os.environ["COS_API_KEY"],
        ibm_service_instance_id=os.environ["COS_SERVICE_INSTANCE_ID"],
        config=Config(signature_version="oauth"),
        endpoint_url=os.environ["COS_ENDPOINT"],
    )


def normalize_salesforce_id(value):
    if value is None or isinstance(value, (dict, list, bool)):
        return None
    normalized = str(value).strip()
    if len(normalized) == 18:
        normalized = normalized[:15]
    return normalized if SALESFORCE_ID_PATTERN.fullmatch(normalized) else None


def extract_monitor_ucid(data):
    if not isinstance(data, dict):
        return None
    for field in MONITOR_UCID_FIELDS:
        value = data.get(field)
        if value is not None and not isinstance(value, (dict, list, bool)):
            normalized = str(value).strip()
            if normalized:
                return normalized
    return None


def extract_uui(data):
    if not isinstance(data, dict):
        return None
    for field in UUI_FIELDS:
        normalized = normalize_salesforce_id(data.get(field))
        if normalized:
            return normalized
    for value in data.values():
        normalized = normalize_salesforce_id(value)
        if normalized:
            return normalized
    return None


def list_cos_objects(cos, bucket, start_date, end_date):
    start = datetime.combine(start_date, time.min, tzinfo=timezone.utc)
    end_exclusive = datetime.combine(
        end_date + timedelta(days=1), time.min, tzinfo=timezone.utc
    )
    paginator = cos.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Delimiter="/"):
        for item in page.get("Contents", []) or []:
            key = item.get("Key", "")
            modified = item.get("LastModified")
            if (
                not key.lower().endswith(".json")
                or "/" in key
                or "\\" in key
                or modified is None
            ):
                continue
            if modified.tzinfo is None:
                modified = modified.replace(tzinfo=timezone.utc)
            else:
                modified = modified.astimezone(timezone.utc)
            if start <= modified < end_exclusive:
                yield key, modified


def read_cos_object(cos, bucket, key, modified):
    row = {
        "cos_file": key,
        "cos_last_modified_utc": modified.isoformat(),
        "monitor_ucid": "",
        "source_uui": "",
        "uui_type": "",
        "lead_report_match": "No",
        "matched_lead_id": "",
        "opportunity_report_match": "No",
        "matched_opportunity_id": "",
        "task_report_match": "No",
        "task_id": "",
        "task_who_id": "",
        "task_what_id": "",
        "match_status": "",
        "error": "",
    }
    try:
        body = cos.get_object(Bucket=bucket, Key=key)["Body"]
        data = json.loads(body.read().decode("utf-8"))
        row["monitor_ucid"] = extract_monitor_ucid(data) or ""
        uui = extract_uui(data)
        if uui:
            row["source_uui"] = uui
            row["uui_type"] = {
                "00Q": "Lead",
                "006": "Opportunity",
                "00T": "Task",
            }[uui[:3]]
        return row
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError) as exc:
        row["error"] = f"Could not read/parse COS JSON: {exc}"
    except Exception as exc:
        LOGGER.exception("Failed to read COS object %s", key)
        row["error"] = f"COS read failed: {exc}"
    return row


def _report_config(report_type):
    catalog_env, schema_env, table_env, id_field = PRESTO_REPORTS[report_type]
    return {
        "catalog": os.getenv(catalog_env),
        "schema": os.getenv(schema_env),
        "table": os.getenv(table_env),
        "id_field": id_field,
    }


def _presto_connection():
    hostname = os.environ["PRESTO_HOSTNAME"]
    port = os.environ["PRESTO_PORT"]
    username = os.environ["PRESTO_USERNAME"]
    protocol = "https" if os.getenv("PRESTO_USE_SSL", "false").lower() in ("true", "1", "yes") else "http"
    verify_ssl = os.getenv("VERIFY_SSL_CERTIFICATES", "true").lower() in ("true", "1", "yes")
    password = os.getenv("PRESTO_PASSWORD")
    return (
        f"{protocol}://{hostname}:{port}/v1/statement",
        username,
        password,
        verify_ssl,
    )


def presto_query(sql, catalog, schema, session):
    url, username, password, verify_ssl = _presto_connection()
    headers = {
        "X-Presto-User": username,
        "X-Presto-Catalog": catalog,
        "X-Presto-Schema": schema,
        "X-Presto-Source": "monitor-ucid-presto-report",
    }
    auth = (username, password) if password else None
    response = session.post(
        url,
        headers=headers,
        data=sql,
        auth=auth,
        timeout=REQUEST_TIMEOUT,
        verify=verify_ssl,
    )
    response.raise_for_status()
    result = response.json()
    columns = [column["name"] for column in result.get("columns", []) or []]
    rows = list(result.get("data", []) or [])

    while result.get("nextUri"):
        if result.get("error"):
            raise RuntimeError(f"Presto query failed: {result['error']}")
        response = session.get(
            result["nextUri"],
            headers=headers,
            auth=auth,
            timeout=REQUEST_TIMEOUT,
            verify=verify_ssl,
        )
        response.raise_for_status()
        result = response.json()
        if result.get("error"):
            raise RuntimeError(f"Presto query failed: {result['error']}")
        if result.get("columns"):
            columns = [column["name"] for column in result["columns"]]
        rows.extend(result.get("data", []) or [])

    if result.get("error"):
        raise RuntimeError(f"Presto query failed: {result['error']}")
    state = (result.get("stats") or {}).get("state")
    if state and state != "FINISHED":
        raise RuntimeError(f"Presto query ended in state {state}")
    return [dict(zip(columns, values)) for values in rows]


def _id_query(report_type, ids):
    config = _report_config(report_type)
    full_table = f"{config['catalog']}.{config['schema']}.{config['table']}"
    id_field = config["id_field"]
    conditions = []
    for sf_id in ids:
        safe_id = normalize_salesforce_id(sf_id)
        if not safe_id:
            continue
        if report_type == "lead":
            conditions.append(f"{id_field} = '{safe_id}'")
        else:
            conditions.append(f"{id_field} LIKE '{safe_id}%'")
    if not conditions:
        return None
    return f"SELECT * FROM {full_table} WHERE ({' OR '.join(conditions)})"


def fetch_report_matches(report_type, ids, session):
    unique_ids = sorted({sf_id for sf_id in ids if normalize_salesforce_id(sf_id)})
    if not unique_ids:
        return []

    config = _report_config(report_type)
    if not all(config[name] for name in ("catalog", "schema", "table")):
        raise RuntimeError(
            f"Missing catalog/schema/table configuration for {report_type} report."
        )

    rows = []
    for offset in range(0, len(unique_ids), PRESTO_QUERY_ID_BATCH_SIZE):
        query = _id_query(
            report_type,
            unique_ids[offset : offset + PRESTO_QUERY_ID_BATCH_SIZE],
        )
        rows.extend(presto_query(query, config["catalog"], config["schema"], session))
        LOGGER.info(
            "Queried %s report IDs: %s/%s",
            report_type,
            min(offset + PRESTO_QUERY_ID_BATCH_SIZE, len(unique_ids)),
            len(unique_ids),
        )
    return rows


def _field_value(row, field_name):
    target = field_name.lower()
    for key, value in row.items():
        if key.lower() == target:
            return value
    return None


def _normalized_report_id(value):
    normalized = normalize_salesforce_id(value)
    return normalized.lower() if normalized else None


def index_report_rows(rows, field_name):
    indexed = {}
    for row in rows:
        record_id = _normalized_report_id(_field_value(row, field_name))
        if record_id:
            indexed.setdefault(record_id, []).append(row)
    return indexed


def _task_linked_id(task_rows, field_name, expected_prefix):
    for task in task_rows:
        value = normalize_salesforce_id(_field_value(task, field_name))
        if value and value.startswith(expected_prefix):
            return value
    return None


def apply_report_matches(cos_rows, lead_rows, opportunity_rows, task_rows):
    lead_index = index_report_rows(lead_rows, "id")
    opportunity_index = index_report_rows(opportunity_rows, "opportunity_id_c")
    task_index = index_report_rows(task_rows, "activity_id_c")

    for row in cos_rows:
        source_uui = row["source_uui"]
        if not source_uui or row["error"]:
            row["match_status"] = "COS read error" if row["error"] else "No valid UUI"
            continue

        lead_id = source_uui if source_uui.startswith("00Q") else None
        opportunity_id = source_uui if source_uui.startswith("006") else None
        task_rows_for_id = task_index.get(source_uui.lower(), []) if source_uui.startswith("00T") else []

        if task_rows_for_id:
            row["task_report_match"] = "Yes"
            row["task_id"] = source_uui
            lead_id = lead_id or _task_linked_id(task_rows_for_id, "WhoId", "00Q")
            opportunity_id = opportunity_id or _task_linked_id(task_rows_for_id, "WhatId", "006")
            row["task_who_id"] = _task_linked_id(task_rows_for_id, "WhoId", "00Q") or ""
            row["task_what_id"] = _task_linked_id(task_rows_for_id, "WhatId", "006") or ""
        elif source_uui.startswith("00T"):
            row["task_id"] = source_uui

        lead_match = lead_index.get(lead_id.lower(), []) if lead_id else []
        opportunity_match = opportunity_index.get(opportunity_id.lower(), []) if opportunity_id else []
        if lead_match:
            row["lead_report_match"] = "Yes"
            row["matched_lead_id"] = normalize_salesforce_id(
                _field_value(lead_match[0], "id")
            ) or lead_id
        else:
            row["matched_lead_id"] = lead_id or ""
        if opportunity_match:
            row["opportunity_report_match"] = "Yes"
            row["matched_opportunity_id"] = normalize_salesforce_id(
                _field_value(opportunity_match[0], "opportunity_id_c")
            ) or opportunity_id
        else:
            row["matched_opportunity_id"] = opportunity_id or ""

        if row["lead_report_match"] == "Yes" or row["opportunity_report_match"] == "Yes":
            row["match_status"] = "Lead/Opportunity matched"
        elif row["task_report_match"] == "Yes":
            row["match_status"] = "Task found; no Lead/Opportunity match"
        else:
            row["match_status"] = "No matching report row"


def build_excel_report(rows, output_path):
    columns = [
        "cos_file",
        "cos_last_modified_utc",
        "monitor_ucid",
        "source_uui",
        "uui_type",
        "match_status",
        "lead_report_match",
        "matched_lead_id",
        "opportunity_report_match",
        "matched_opportunity_id",
        "task_report_match",
        "task_id",
        "task_who_id",
        "task_what_id",
        "error",
    ]
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "UCID Matches"
    sheet.append(columns)
    for row in rows:
        sheet.append([row.get(column, "") for column in columns])

    header_fill = PatternFill("solid", fgColor="1F4E78")
    for cell in sheet[1]:
        cell.font = Font(color="FFFFFF", bold=True)
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal="center", vertical="center")
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions

    for column_cells in sheet.columns:
        max_length = max(len(str(cell.value or "")) for cell in column_cells)
        column_letter = get_column_letter(column_cells[0].column)
        sheet.column_dimensions[column_letter].width = min(max(max_length + 2, 14), 60)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    workbook.save(output_path)


def main():
    load_dotenv()
    args = parse_args()
    if args.start_date > args.end_date:
        raise ValueError("--start-date must be on or before --end-date.")

    require_environment(
        "COS_API_KEY",
        "COS_SERVICE_INSTANCE_ID",
        "COS_ENDPOINT",
        "COS_BUCKET",
        "PRESTO_HOSTNAME",
        "PRESTO_PORT",
        "PRESTO_USERNAME",
    )
    for report_type, (catalog_env, schema_env, table_env, _) in PRESTO_REPORTS.items():
        require_environment(catalog_env, schema_env, table_env)

    cos = make_cos_client()
    objects = list(
        list_cos_objects(cos, os.environ["COS_BUCKET"], args.start_date, args.end_date)
    )
    LOGGER.info("Found %s root-level COS JSON objects in date range", len(objects))

    cos_rows = []
    with ThreadPoolExecutor(max_workers=COS_READ_WORKERS) as executor:
        futures = {
            executor.submit(read_cos_object, cos, os.environ["COS_BUCKET"], key, modified): key
            for key, modified in objects
        }
        for completed, future in enumerate(as_completed(futures), start=1):
            cos_rows.append(future.result())
            if completed % 500 == 0:
                LOGGER.info("Read %s/%s COS objects", completed, len(objects))
    cos_rows.sort(key=lambda row: (row["cos_last_modified_utc"], row["cos_file"]))

    ids_by_type = {"lead": set(), "opportunity": set(), "task": set()}
    for row in cos_rows:
        source_uui = row["source_uui"]
        if source_uui.startswith("00Q"):
            ids_by_type["lead"].add(source_uui)
        elif source_uui.startswith("006"):
            ids_by_type["opportunity"].add(source_uui)
        elif source_uui.startswith("00T"):
            ids_by_type["task"].add(source_uui)

    with requests.Session() as session:
        task_rows = fetch_report_matches("task", ids_by_type["task"], session)
        for task in task_rows:
            who_id = normalize_salesforce_id(_field_value(task, "WhoId"))
            what_id = normalize_salesforce_id(_field_value(task, "WhatId"))
            if who_id and who_id.startswith("00Q"):
                ids_by_type["lead"].add(who_id)
            if what_id and what_id.startswith("006"):
                ids_by_type["opportunity"].add(what_id)

        lead_rows = fetch_report_matches("lead", ids_by_type["lead"], session)
        opportunity_rows = fetch_report_matches(
            "opportunity", ids_by_type["opportunity"], session
        )

    apply_report_matches(cos_rows, lead_rows, opportunity_rows, task_rows)
    output_path = args.output or (
        Path(__file__).resolve().parent
        / "temp"
        / f"monitor_ucid_presto_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
    )
    build_excel_report(cos_rows, output_path)
    matched = sum(
        row["match_status"] == "Lead/Opportunity matched" for row in cos_rows
    )
    LOGGER.info(
        "Wrote %s rows (%s matched) to %s",
        len(cos_rows),
        matched,
        output_path,
    )
    print(f"Excel report: {output_path}")
    print(f"COS JSON rows: {len(cos_rows)}; matched: {matched}")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    main()
