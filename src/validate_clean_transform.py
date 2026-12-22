# ######################################################################
# #  Program     : validate_clean_transform.py                         #
# #  Task        : Batch 16 - Python Task 7                            #
# #  Purpose     : Validate order files, clean and transform rows,     #
# #                quarantine bad rows and load the rest to the DB     #
# #  Author      : Darshana.K                                          #
# #  Mentor      : MadhanPrasad Mathivanan                             #
# #  Date        : 22-12-2026                                          #
# #  Input       : data/incoming/*.csv, config/settings.ini            #
# #  Output      : stg_clean_pharmacy_orders table,                    #
# #                output/quarantined_orders.csv,                      #
# #                logs/validation_transform.log                       #
# #  Run         : python src/validate_clean_transform.py              #
# ######################################################################

# PSEUDOCODE
#   1. Read settings.ini, set up logging and folders
#   2. For each CSV: check size and header; reject if it fails
#   3. Clean the valid rows and remove duplicate order_id
#   4. Quarantine bad rows; filter out cancelled orders
#   5. Calculate amounts, load the table, archive files, reconcile

# Standard library modules
import configparser
import logging
import shutil
import sys
from pathlib import Path

# Third-party libraries
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# Repository root and target table name
ROOT = Path(__file__).resolve().parents[1]
TABLE = "stg_clean_pharmacy_orders"


# Read database, path and validation settings
def load_config():
    config = configparser.ConfigParser(interpolation=None)
    if not config.read(ROOT / "config" / "settings.ini"):
        raise FileNotFoundError("config/settings.ini not found")
    return config


# Create folders and start logging to screen and file
def setup(config):
    paths = {key: ROOT / value for key, value in config["paths"].items()}
    for folder in (paths["archive_dir"], paths["rejected_dir"],
                   paths["quarantine_csv"].parent, paths["log_file"].parent):
        folder.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler(paths["log_file"], encoding="utf-8")])
    return paths


# Build the database connection
def get_engine(config):
    db = config["database"]
    if db.get("url"):  # optional SQLite fallback
        return create_engine(db["url"])
    return create_engine(URL.create(
        "postgresql+psycopg2", username=db["user"], password=db["password"],
        host=db["host"], port=db.getint("port"), database=db["dbname"]))


# File-level checks before reading the full file
def passes_gate(path, min_size, required):
    # Check 1: file size
    size = path.stat().st_size
    if size < min_size:
        logging.warning("REJECTED %s: size %d bytes < %d bytes", path.name, size, min_size)
        return False
    try:
        # Check 2: read only the header line
        columns = pd.read_csv(path, nrows=0).columns
    except (ValueError, UnicodeDecodeError) as error:
        logging.warning("REJECTED %s: unreadable header (%s)", path.name, error)
        return False
    missing = [name for name in required if name not in columns]
    if missing:
        logging.warning("REJECTED %s: missing columns %s", path.name, ", ".join(missing))
        return False
    logging.info("File gate passed: %s", path.name)
    return True


# Convert both date formats to a real date
def parse_dates(column):
    # Each format is parsed explicitly so day and month never swap
    column = column.str.strip()
    iso = pd.to_datetime(column, format="%Y-%m-%d", errors="coerce")
    dmy = pd.to_datetime(column, format="%d/%m/%Y", errors="coerce")
    dates = iso.fillna(dmy)
    if dates.isna().any():
        raise ValueError(f"Unrecognised order_date: {column[dates.isna()].tolist()}")
    return dates.dt.date


# Clean text, dates and numbers, then remove duplicates
def clean(df):
    # Trim spaces and change text to uppercase
    for name in ["order_id", "drug_code", "hcp_name", "territory", "order_status"]:
        df[name] = df[name].fillna("").str.strip().str.upper()
    df["order_date"] = parse_dates(df["order_date"])
    # Set data types; a missing rebate becomes 0
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype("int64")
    df["unit_price_usd"] = pd.to_numeric(df["unit_price_usd"]).astype("float64")
    df["rebate_pct"] = pd.to_numeric(df["rebate_pct"]).fillna(0.0).astype("float64")
    # Keep the last record for each order_id
    return df.drop_duplicates(subset="order_id", keep="last")


# Separate valid, quarantined and cancelled rows
def split_rows(df, max_rebate):
    # Business rules
    bad_qty = df["vials_qty"] <= 0
    bad_rebate = (df["rebate_pct"] < 0) | (df["rebate_pct"] > max_rebate)
    reasons = pd.Series("", index=df.index)
    reasons[bad_qty] = "INVALID_QTY"
    reasons[bad_rebate] = "REBATE_OUT_OF_RANGE"
    reasons[bad_qty & bad_rebate] = "INVALID_QTY;REBATE_OUT_OF_RANGE"
    bad = bad_qty | bad_rebate
    # Cancelled rows that broke no rule are only counted
    cancelled = ~bad & (df["order_status"] == "CANCELLED")
    quarantined = df[bad].assign(rejection_reason=reasons[bad])
    valid = df[~bad & ~cancelled].copy()
    return valid, quarantined, int(cancelled.sum())


# Calculate gross and net revenue
def add_amounts(df):
    df["gross_amount_usd"] = (df["vials_qty"] * df["unit_price_usd"]).round(2)
    df["net_amount_usd"] = (df["gross_amount_usd"] * (1 - df["rebate_pct"] / 100)).round(2)
    return df


# Create, empty and fill the table in one transaction
def load_to_db(engine, sql_file, df):
    with engine.begin() as conn:
        conn.execute(text(sql_file.read_text(encoding="utf-8")))
        command = "DELETE FROM" if engine.dialect.name == "sqlite" else "TRUNCATE TABLE"
        conn.execute(text(f"{command} {TABLE}"))
        df.to_sql(name=TABLE, con=conn, if_exists="append", index=False)


# Show a DataFrame as a table in the console and log file
def log_table(title, df):
    rows = [list(df.columns)]
    for record in df.itertuples(index=False):
        # Money and percentage columns always show 2 decimals
        rows.append([f"{v:.2f}" if name.endswith(("_usd", "_pct")) else str(v)
                     for name, v in zip(df.columns, record)])
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    lines = ["| " + " | ".join(c.ljust(w) for c, w in zip(row, widths)) + " |" for row in rows]
    lines.insert(1, "|" + "|".join("-" * (w + 2) for w in widths) + "|")
    logging.info("%s\n%s", title, "\n".join(lines))


# Run the whole pipeline
def main():
    config = load_config()
    paths = setup(config)
    rules = config["validation"]
    required = [name.strip() for name in rules["required_columns"].split(",")]

    # Step 1: validate each file and reject bad ones
    good_files = []
    for path in sorted(paths["incoming_dir"].glob("*.csv")):
        if passes_gate(path, rules.getint("min_file_size_bytes"), required):
            good_files.append(path)
        else:
            shutil.move(str(path), str(paths["rejected_dir"] / path.name))

    if not good_files:
        logging.info("No valid files to process")
        return

    # All valid files form one batch, so one load cannot overwrite another
    # Step 2: clean and split the rows
    source = pd.concat([pd.read_csv(p, dtype=str) for p in good_files], ignore_index=True)
    source_rows = len(source)
    cleaned = clean(source[required].copy())
    duplicates = source_rows - len(cleaned)
    valid, quarantined, cancelled = split_rows(cleaned, rules.getfloat("max_rebate_pct"))
    valid = add_amounts(valid)

    # Step 3: save quarantine file and load valid rows
    quarantined.to_csv(paths["quarantine_csv"], index=False, float_format="%.2f")
    load_to_db(get_engine(config), paths["sql_init_file"], valid)
    logging.info("Loaded %d rows into %s", len(valid), TABLE)

    # Show the loaded and quarantined rows as tables
    loaded = pd.read_sql(f"SELECT * FROM {TABLE}", get_engine(config))
    log_table("Table 1: " + TABLE, loaded.drop(columns="loaded_at"))
    log_table("Table 2: quarantined_orders", quarantined)

    # Step 4: archive files only after a successful load
    for path in good_files:
        shutil.move(str(path), str(paths["archive_dir"] / path.name))
        logging.info("Archived %s", path.name)

    # Step 5: reconciliation - all source rows must be counted
    logging.info("Duplicate rows dropped: %d", duplicates)
    logging.info("Cancelled rows filtered: %d", cancelled)
    total = len(valid) + len(quarantined) + duplicates + cancelled
    status = "BALANCED" if source_rows == total else "MISMATCH"
    logging.info("Reconciliation: source %d = loaded %d + quarantined %d + duplicate %d "
                 "+ cancelled %d (%s)", source_rows, len(valid), len(quarantined),
                 duplicates, cancelled, status)
    logging.info("Total gross: %.2f | Total net: %.2f",
                 valid["gross_amount_usd"].sum(), valid["net_amount_usd"].sum())


# Entry point: log any error and exit with code 1
if __name__ == "__main__":
    try:
        main()
    except Exception:
        logging.exception("Pipeline failed")
        sys.exit(1)