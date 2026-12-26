#!/usr/bin/env python3
# filepath: /workspaces/dbt-duckdb/update_d1.py
import os
import subprocess
import tempfile
import duckdb
import re
import json
import argparse
import time
from itertools import islice


def export_duckdb_to_sqlite(duckdb_filename: str, sqlite_filename: str, sample: bool = False, tables_to_export: list = None) -> None:
    if not tables_to_export:
        print("No tables provided for export. Skipping export.")
        return
    if os.path.exists(sqlite_filename):
        print(f"Overwriting existing {sqlite_filename} file.")
        os.remove(sqlite_filename)
    duck_conn = duckdb.connect(duckdb_filename, read_only=True)
    # Attach SQLite database. The 'READ_ONLY false' option allows writing to the attached DB
    # even if the main DuckDB connection is read-only.
    duck_conn.execute(f"ATTACH '{sqlite_filename}' AS sqlite_db (TYPE SQLITE, READ_ONLY false)")

    all_tables = duck_conn.execute("SHOW TABLES;").fetchall()
    tables = [t for t in all_tables if t[0] in tables_to_export]
    if not tables:
        print("No matching tables found in DuckDB. Skipping export.")
        duck_conn.close()
        return
    print(
        f"Exporting only the following tables: {', '.join([t[0] for t in tables])}")

    # Fetch all column metadata in a single query to avoid N+1 performance issue
    all_columns_query = "SELECT table_name, column_name, data_type FROM information_schema.columns ORDER BY table_name, ordinal_position"
    all_columns_info = duck_conn.execute(all_columns_query).fetchall()

    table_columns = {}
    for t_name, c_name, d_type in all_columns_info:
        if t_name not in table_columns:
            table_columns[t_name] = []
        table_columns[t_name].append((c_name, d_type))

    for row in tables:
        table_name = row[0]
        print(f" * Exporting table: {table_name}")
        columns_info = table_columns.get(table_name, [])
        if not columns_info:
            print(f"Warning: No column info for table {table_name}")
            continue
        select_cols = []
        for col in columns_info:
            col_name = col[0]
            col_type = "VARCHAR" if "text" in col[1].lower() else "DOUBLE" if (
                "double" in col[1].lower() or "int" in col[1].lower()) else "VARCHAR"
            select_cols.append(f'CAST("{col_name}" AS {col_type}) AS "{col_name}"')

        # Perform single CREATE TABLE AS SELECT to avoid N+1 query overhead
        select_clause = ", ".join(select_cols)
        where_clause = " WHERE random() < 0.01" if sample else ""

        ctas_query = f'CREATE TABLE sqlite_db."{table_name}" AS SELECT {select_clause} FROM {table_name}{where_clause}'

        # Execute CTAS and get the row count natively returned by DuckDB
        total_rows = duck_conn.execute(ctas_query).fetchone()[0]

        if total_rows == 0:
            print(f'Warning: Table "{table_name}" has no rows.')
        else:
            print(f'Inserted {total_rows} rows into "{table_name}".')

    duck_conn.execute("DETACH sqlite_db")
    duck_conn.close()
    print("Export to SQLite complete.")


def dump_table_from_sqlite(db_filename: str, table: str, output_file: str) -> None:
    dump_cmd = f'sqlite3 {db_filename} ".dump {table}"'
    # Use Popen to stream the output line by line to avoid loading the entire dump into memory
    with subprocess.Popen(dump_cmd, shell=True, stdout=subprocess.PIPE, text=True) as process:
        skip_kv_block = False
        total_lines = 0
        skipped_lines = 0
        kv_pattern = re.compile(r'^CREATE TABLE _cf_KV ')

        with open(output_file, "w", encoding="utf-8") as f:
            for line in process.stdout:
                total_lines += 1
                if line.startswith("BEGIN TRANSACTION;") or line.startswith("COMMIT;"):
                    skipped_lines += 1
                    continue
                if kv_pattern.match(line):
                    skip_kv_block = True
                    skipped_lines += 1
                    continue
                if skip_kv_block:
                    skipped_lines += 1
                    if "WITHOUT ROWID;" in line:
                        skip_kv_block = False
                    continue
                f.write(line)

        process.wait()
        if process.returncode != 0:
            raise subprocess.CalledProcessError(process.returncode, dump_cmd)

    print(
        f"Dumped and cleaned table {table} to {output_file}. Processed {total_lines} lines, skipped {skipped_lines} lines.")


def drop_mart_tables_from_d1(tables: list, d1_mode: str, work_dir: str) -> None:
    if not tables:
        return
    flag = "--local" if d1_mode == "local" else "--remote"
    drop_sql_file = os.path.join(work_dir, "drop_tables.sql")
    with open(drop_sql_file, "w", encoding="utf-8") as f:
        for table in tables:
            f.write(f"DROP TABLE IF EXISTS {table};\n")

    # npx --yes: npx itself asks "Ok to proceed? (y)" before fetching wrangler@latest,
    # which blocks forever on a TTY-less CI agent. The trailing --yes is wrangler's
    # own confirmation flag and does not answer npx's prompt.
    drop_cmd = f"npx --yes wrangler@latest d1 execute wdi {flag} --file {drop_sql_file} --yes"
    subprocess.run(drop_cmd, shell=True, check=True)
    print(f"Dropped {len(tables)} tables from D1 database 'wdi'.")


def split_file(file_path: str, max_lines: int = 50000) -> list:
    """
    Splits the file at file_path into chunks with up to max_lines each.
    Returns a list of chunk file paths. If the file is short enough,
    returns a list with the original file.
    """
    base, ext = os.path.splitext(file_path)

    with open(file_path, "r", encoding="utf-8") as f:
        # Read the first batch of lines
        first_chunk = list(islice(f, max_lines))

        # If we reached EOF and haven't filled the chunk
        if len(first_chunk) < max_lines:
            return [file_path]

        # Check if there is at least one more line
        try:
            peek = next(f)
        except StopIteration:
            # File has exactly max_lines. No need to split.
            return [file_path]

        # If we are here, we have max_lines + 1 lines (at least). We must split.
        chunk_files = []
        chunk_index = 0

        # Write the first chunk (from the initial buffer)
        chunk_file = f"{base}_chunk_{chunk_index}{ext}"
        with open(chunk_file, "w", encoding="utf-8") as cf:
            cf.writelines(first_chunk)
        chunk_files.append(chunk_file)
        chunk_index += 1

        # Second chunk processing
        chunk_file = f"{base}_chunk_{chunk_index}{ext}"
        with open(chunk_file, "w", encoding="utf-8") as cf:
            cf.write(peek)
            # Write up to max_lines - 1 more lines
            cf.writelines(islice(f, max_lines - 1))
        chunk_files.append(chunk_file)
        chunk_index += 1

        # Continue processing remaining chunks
        while True:
            try:
                line = next(f)
            except StopIteration:
                break

            chunk_file = f"{base}_chunk_{chunk_index}{ext}"
            with open(chunk_file, "w", encoding="utf-8") as cf:
                cf.write(line)
                cf.writelines(islice(f, max_lines - 1))
            chunk_files.append(chunk_file)
            chunk_index += 1

    print(
        f"Split {file_path} into {len(chunk_files)} chunks (threshold = {max_lines} lines).")
    return chunk_files


def update_d1_table_from_dump(sql_dump_file: str, d1_mode: str) -> None:
    flag = "--local" if d1_mode == "local" else "--remote"
    # npx --yes as above: keep npx from prompting before wrangler runs.
    update_cmd = f"npx --yes wrangler@latest d1 execute wdi {flag} --file {sql_dump_file} --yes"
    max_retries = 3
    attempt = 0
    while attempt < max_retries:
        try:
            subprocess.run(update_cmd, shell=True, check=True)
            print(f"Updated D1 table using dump file {sql_dump_file}.")
            return
        except subprocess.CalledProcessError as e:
            attempt += 1
            print(
                f"Attempt {attempt} of {max_retries} failed for updating D1 table via dump file {sql_dump_file}. Error: {e}")
            if attempt == max_retries:
                raise
            else:
                wait_time = 5 * attempt
                print(f"Waiting for {wait_time} seconds before retrying...")
                time.sleep(wait_time)


def update_d1_table_from_dump_chunks(sql_dump_file: str, d1_mode: str, max_lines: int = 50000) -> None:
    """
    Splits the sql_dump_file into chunks (if necessary) and then updates D1
    by executing each chunk sequentially.
    """
    chunk_files = split_file(sql_dump_file, max_lines=max_lines)
    for chunk in chunk_files:
        update_d1_table_from_dump(chunk, d1_mode)


def main():
    parser = argparse.ArgumentParser(
        description="Update D1 tables using changed tables JSON output")
    parser.add_argument("changed_tables_json",
                        help="JSON file containing table names to update")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--local", action="store_true",
                       help="Set D1 mode to local")
    group.add_argument("--remote", action="store_true",
                       help="Set D1 mode to remote")
    parser.add_argument("--sample", action="store_true",
                        help="Enable sampling mode for export (default is unsampled)")
    args = parser.parse_args()

    with open(args.changed_tables_json, "r", encoding="utf-8") as f:
        changed_tables = json.load(f)
    duckdb_filename = "wdi.duckdb"
    d1_mode = "local" if args.local else "remote"

    with tempfile.TemporaryDirectory() as sqlite_dir:
        sqlite_filename = os.path.join(sqlite_dir, "wdi.sqlite3")
        print(
            f"Exporting selected tables to SQLite database in {sqlite_dir} ...")
        export_duckdb_to_sqlite(
            duckdb_filename, sqlite_filename, sample=args.sample, tables_to_export=changed_tables)
        print(f"Dropping tables: {', '.join(changed_tables)}")
        drop_mart_tables_from_d1(changed_tables, d1_mode, sqlite_dir)

        for table in changed_tables:
            print(f"Processing table {table} for D1 update...")
            table_dump_file = os.path.join(sqlite_dir, f"{table}.sql")
            dump_table_from_sqlite(sqlite_filename, table, table_dump_file)
            # Use our new function that handles splitting if the dump file is huge.
            update_d1_table_from_dump_chunks(
                table_dump_file, d1_mode, max_lines=250000)
        print("D1 update process complete.")


if __name__ == '__main__':
    main()
