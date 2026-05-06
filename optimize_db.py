#!/usr/bin/env python3
"""
optimize_db.py - Hydrus database optimization and migration helper
==================================================================

Run this script to apply one-time optimizations to an existing Hydrus database
without having to boot the full client.  It is safe to run on a live database
directory as long as the Hydrus client is NOT running at the same time.

What it does
------------
1. Verifies the database files exist and are not locked.
2. Runs PRAGMA optimize on every attached database so SQLite can selectively
   update query-planner statistics for tables that need it.
3. Runs PRAGMA wal_checkpoint(TRUNCATE) to shrink WAL files that may have grown
   large during heavy import sessions.
4. Runs ANALYZE on a small set of high-traffic tables so index-selection is
   optimal for tag searches and file lookups.
5. Prints a before/after size report for each database file.

Usage
-----
    python optimize_db.py [--db_dir /path/to/db]

If --db_dir is omitted the script tries to locate the default hydrus db
directory (install_dir/db).

The script is read-only except for the statistics tables inside the SQLite
files themselves; no user data is modified.
"""

import argparse
import os
import sqlite3
import sys
import time


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _human_bytes( n: int ) -> str:
    for unit in ( 'B', 'KB', 'MB', 'GB', 'TB' ):
        if abs( n ) < 1024.0:
            return f'{n:.1f} {unit}'
        n /= 1024.0
    return f'{n:.1f} PB'


def _db_size( path: str ) -> int:
    try:
        return os.path.getsize( path )
    except OSError:
        return 0


def _check_not_locked( db_path: str ) -> None:
    wal = db_path + '-wal'
    journal = db_path + '-journal'
    if os.path.exists( wal ):
        print( f'  WARNING: WAL file exists for {db_path}. The client may still be running.' )
    if os.path.exists( journal ):
        print( f'  WARNING: TRUNCATE journal file exists for {db_path}. The client may still be running.' )


# ---------------------------------------------------------------------------
# Core optimisation routine
# ---------------------------------------------------------------------------

# High-traffic tables whose statistics benefit most from targeted ANALYZE.
# These cover the hot paths: file lookups, tag searches, URL mapping.
_ANALYZE_TARGETS = [
    # file storage / search
    'current_files',
    'deleted_files',
    'file_inbox',
    'files_info',
    # tag/mapping core
    'current_mappings_8_ac',  # typical combined-files mapping table suffix
    'tags',
    'local_tags_cache',
    # URL map
    'url_map',
    'urls',
]


def _optimize_single_db( db_path: str, journal_mode: str = 'WAL' ) -> None:
    print( f'\nOptimizing: {db_path}' )
    if not os.path.exists( db_path ):
        print( '  File not found, skipping.' )
        return

    _check_not_locked( db_path )

    size_before = _db_size( db_path )
    print( f'  Size before: {_human_bytes( size_before )}' )

    conn = sqlite3.connect( db_path, isolation_level = None )
    c = conn.cursor()

    # ---- 1. PRAGMA optimize ----
    print( '  Running PRAGMA optimize ...' )
    t0 = time.monotonic()
    c.execute( 'PRAGMA optimize;' )
    print( f'    done in {time.monotonic() - t0:.2f}s' )

    # ---- 2. WAL checkpoint ----
    if journal_mode == 'WAL' and os.path.exists( db_path + '-wal' ):
        wal_size_before = _db_size( db_path + '-wal' )
        print( f'  WAL file size before checkpoint: {_human_bytes( wal_size_before )}' )
        print( '  Running PRAGMA wal_checkpoint(TRUNCATE) ...' )
        t0 = time.monotonic()
        c.execute( 'PRAGMA wal_checkpoint(TRUNCATE);' )
        print( f'    done in {time.monotonic() - t0:.2f}s' )
        wal_size_after = _db_size( db_path + '-wal' )
        print( f'  WAL file size after checkpoint:  {_human_bytes( wal_size_after )}' )

    # ---- 3. Targeted ANALYZE ----
    # Fetch all table names once so we can skip non-existent tables gracefully.
    existing_tables = {
        row[0]
        for row in c.execute( "SELECT name FROM sqlite_master WHERE type = 'table';" )
    }

    analyzed = 0
    for table in _ANALYZE_TARGETS:
        if table in existing_tables:
            c.execute( f'ANALYZE {table};' )
            analyzed += 1

    # Also ANALYZE any current_mappings_* tables (there can be many).
    mapping_tables = [ t for t in existing_tables if t.startswith( 'current_mappings_' ) ]
    for table in mapping_tables:
        c.execute( f'ANALYZE {table};' )
        analyzed += 1

    print( f'  Ran ANALYZE on {analyzed} table(s).' )

    # Reload planner stats after the ANALYZE run.
    c.execute( 'ANALYZE sqlite_master;' )

    c.close()
    conn.close()

    size_after = _db_size( db_path )
    delta = size_after - size_before
    sign = '+' if delta >= 0 else ''
    print( f'  Size after:  {_human_bytes( size_after )}  ({sign}{_human_bytes( delta )})' )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def _find_default_db_dir() -> str:
    """Return the install_dir/db path if it exists, else current directory."""
    script_dir = os.path.dirname( os.path.abspath( __file__ ) )
    candidate = os.path.join( script_dir, 'db' )
    if os.path.isdir( candidate ):
        return candidate
    return os.getcwd()


def main() -> None:
    parser = argparse.ArgumentParser(
        description = 'Optimize Hydrus database files (run with the client closed).'
    )
    parser.add_argument(
        '-d', '--db_dir',
        default = None,
        help = 'Path to the Hydrus database directory (default: install_dir/db)',
    )
    parser.add_argument(
        '--journal_mode',
        default = 'WAL',
        choices = [ 'WAL', 'TRUNCATE', 'PERSIST', 'MEMORY', 'DELETE' ],
        help = 'Journal mode the database was created with (default: WAL)',
    )
    args = parser.parse_args()

    db_dir = args.db_dir if args.db_dir else _find_default_db_dir()

    if not os.path.isdir( db_dir ):
        print( f'Error: db_dir "{db_dir}" does not exist or is not a directory.' )
        sys.exit( 1 )

    print( f'Hydrus DB Optimizer' )
    print( f'===================' )
    print( f'Database directory: {db_dir}' )
    print( '' )
    print( 'IMPORTANT: Make sure the Hydrus client is NOT running before continuing.' )
    print( '' )

    db_files = [ f for f in os.listdir( db_dir ) if f.endswith( '.db' ) and not f.endswith( '.temp.db' ) ]

    if not db_files:
        print( 'No .db files found in the specified directory.' )
        sys.exit( 1 )

    db_files.sort()
    print( f'Found {len(db_files)} database file(s): {", ".join(db_files)}' )

    for db_filename in db_files:
        db_path = os.path.join( db_dir, db_filename )
        _optimize_single_db( db_path, journal_mode = args.journal_mode )

    print( '\nDone. All databases have been optimized.' )


if __name__ == '__main__':
    main()
