"""
main.py — Orchestrator for the Polymarket Battlefield Profiler.

Runs the on-chain participant analysis and live WebSocket requoting
latency capture, then renders a unified TUI report.

Usage (from repo root lag_arb_rs, not from inside battlefield/):
    python3 -m battlefield [--hours 6] [--markets 30] [--live-secs 300]
                          [--btc-threshold 5.0] [--skip-onchain] [--skip-live]
    ./battlefield/run.sh   # same, when run from repo root
"""
from __future__ import annotations

import argparse
import os
import sys
from typing import Optional

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from .onchain import BattlefieldReport, run_onchain_analysis
from .requote import RequoteReport, run_requote_analysis
from .tui import BattlefieldProgress, console, render_full_report


def main():
    parser = argparse.ArgumentParser(
        description="Polymarket 5M BTC Battlefield Profiler",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Run from the lag_arb_rs directory so Python can import the package.\n"
            "Examples:\n"
            "  cd ..   # if you are inside battlefield/\n"
            "  python3 -m battlefield                         # full run (6h on-chain + 5m live)\n"
            "  python3 -m battlefield --skip-live             # on-chain only\n"
            "  python3 -m battlefield --skip-onchain --live-secs 60  # quick live capture\n"
            "  ./battlefield/run.sh --skip-live                 # launcher from repo root\n"
        ),
    )
    parser.add_argument("--hours", type=float, default=6,
                        help="Hours of on-chain history to scan (default: 6)")
    parser.add_argument("--markets", type=int, default=30,
                        help="Max markets to analyze (default: 30)")
    parser.add_argument("--live-secs", type=float, default=300,
                        help="Seconds of live WebSocket capture (default: 300)")
    parser.add_argument("--btc-threshold", type=float, default=5.0,
                        help="BTC price move threshold in USD (default: 5.0)")
    parser.add_argument("--skip-onchain", action="store_true",
                        help="Skip on-chain analysis")
    parser.add_argument("--skip-live", action="store_true",
                        help="Skip live WebSocket capture")
    parser.add_argument("--rpc", type=str, default=None,
                        help="Polygon RPC URL (overrides POLY_RPC_URL env var)")
    args = parser.parse_args()

    rpc_url = args.rpc or os.environ.get("POLY_RPC_URL")

    if not args.skip_onchain and not rpc_url:
        console.print("[red bold]ERROR:[/] Set POLY_RPC_URL in .env or pass --rpc <url>")
        sys.exit(1)

    onchain_report: Optional[BattlefieldReport] = None
    requote_report: Optional[RequoteReport] = None

    # ── Phase 1: On-Chain Analysis ────────────────────────────────────────

    if not args.skip_onchain:
        console.print()
        console.rule("[bold bright_blue]Phase 1: On-Chain Participant Analysis[/]")
        console.print()

        with BattlefieldProgress() as progress:
            onchain_report = run_onchain_analysis(
                rpc_url=rpc_url,
                hours=args.hours,
                max_markets=args.markets,
                on_progress=progress.update,
            )

    # ── Phase 2: Live WebSocket Capture ───────────────────────────────────

    if not args.skip_live:
        console.print()
        console.rule("[bold magenta]Phase 2: Live Requote Latency Capture[/]")
        console.print()

        with BattlefieldProgress() as progress:
            requote_report = run_requote_analysis(
                duration_secs=args.live_secs,
                btc_move_threshold=args.btc_threshold,
                on_progress=progress.update,
            )

    # ── Phase 3: Render Report ────────────────────────────────────────────

    if onchain_report is None and requote_report is None:
        console.print("[yellow]Nothing to report — both phases were skipped.[/]")
        return

    console.print()
    console.rule("[bold bright_white]BATTLEFIELD REPORT[/]")
    render_full_report(onchain=onchain_report, requote=requote_report)


if __name__ == "__main__":
    main()
