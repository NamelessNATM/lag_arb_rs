"""
tui.py — Rich-based TUI for the Polymarket Battlefield Profiler.

Renders on-chain participant profiles and WebSocket requoting latency
data as styled panels, tables, and bar charts.  Also provides a live
progress display used during data collection.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Optional

from rich.columns import Columns
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.table import Table
from rich.text import Text

from .onchain import BattlefieldReport, ParticipantProfile
from .requote import RequoteReport

# ─── Color Scheme ────────────────────────────────────────────────────────────

STRATEGY_COLORS = {
    "MARKET MAKER": "green",
    "SNIPER BOT": "red",
    "HYBRID BOT": "yellow",
    "WHALE": "magenta",
    "TAKER": "cyan",
    "RETAIL": "dim",
    "UNCLASSIFIED": "white",
}

SPEED_COLORS = {
    "SAME BLOCK (<2s)": "bold red",
    "<5s": "red",
    "<15s": "yellow",
    "<60s": "cyan",
    ">60s": "dim",
    "N/A": "dim",
}

console = Console()


# ─── Live Progress Manager ───────────────────────────────────────────────────

class BattlefieldProgress:
    """Manages a Rich Live display during data collection phases."""

    def __init__(self):
        self._lines: list[tuple[str, str]] = []
        self._phase = ""
        self._detail = ""
        self._live: Optional[Live] = None

    def _build_panel(self) -> Panel:
        table = Table.grid(padding=(0, 2))
        table.add_column(style="bold cyan", width=16)
        table.add_column()

        for phase, detail in self._lines[-15:]:
            style = "dim" if phase != self._phase else "bold"
            table.add_row(f"[{style}]{phase}[/]", f"[{style}]{detail}[/]")

        return Panel(
            table,
            title="[bold white]BATTLEFIELD PROFILER[/]",
            subtitle="[dim]collecting data...[/]",
            border_style="blue",
            padding=(1, 2),
        )

    def update(self, phase: str, detail: str, *_extra):
        self._phase = phase
        self._detail = detail
        self._lines.append((phase, detail))
        if self._live:
            self._live.update(self._build_panel())

    def __enter__(self):
        self._live = Live(self._build_panel(), console=console, refresh_per_second=4)
        self._live.__enter__()
        return self

    def __exit__(self, *args):
        if self._live:
            self._live.__exit__(*args)
            self._live = None


# ─── Report Rendering ────────────────────────────────────────────────────────

def render_full_report(
    onchain: Optional[BattlefieldReport] = None,
    requote: Optional[RequoteReport] = None,
):
    """Render the complete battlefield report to the terminal."""
    console.print()
    _render_header(onchain, requote)

    if onchain and onchain.participants:
        console.print()
        _render_strategy_distribution(onchain)
        console.print()
        _render_participants_table(onchain)
        console.print()
        _render_detailed_profiles(onchain)
        console.print()
        _render_competitive_landscape(onchain)

    if requote:
        console.print()
        _render_requote_dashboard(requote)

    console.print()


# ─── Header ──────────────────────────────────────────────────────────────────

def _render_header(
    onchain: Optional[BattlefieldReport],
    requote: Optional[RequoteReport],
):
    rows = Table.grid(padding=(0, 3))
    rows.add_column(style="bold white", width=22)
    rows.add_column(style="white")

    if onchain:
        rows.add_row("Markets analyzed", str(onchain.markets_analyzed))
        rows.add_row("Time window", f"{onchain.hours_scanned:.1f} hours")
        rows.add_row(
            "Block range",
            f"{onchain.block_range[0]:,}  ->  {onchain.block_range[1]:,}",
        )
        rows.add_row("Participants", str(len(onchain.participants)))
        rows.add_row("Total trades", f"{onchain.total_trades:,}")
        rows.add_row("Total volume", f"${onchain.total_volume:,.2f} USDC")
        rows.add_row("Avg trade size", f"${onchain.avg_trade_size:,.2f}")
        if onchain.unfiltered_fallback:
            rows.add_row(
                "[yellow]Note[/]",
                "[yellow]Token-ID filter missed — using unfiltered exchange activity[/]",
            )

    if requote:
        if onchain:
            rows.add_row("", "")
        rows.add_row("Live capture", f"{requote.duration_seconds:.0f}s on {requote.market_slug}")
        rows.add_row("BTC move threshold", f"${requote.btc_move_threshold:.1f}")
        if requote.error:
            rows.add_row("[red]WS Error[/]", f"[red]{requote.error}[/]")

    title = "[bold white]POLYMARKET 5M BTC  —  BATTLEFIELD REPORT[/]"
    ts_line = ""
    if onchain and onchain.scan_timestamp:
        ts_line = f"[dim]{onchain.scan_timestamp}[/]"

    console.print(
        Panel(
            rows,
            title=title,
            subtitle=ts_line,
            border_style="bright_blue",
            padding=(1, 3),
        )
    )


# ─── Strategy Distribution ──────────────────────────────────────────────────

def _render_strategy_distribution(report: BattlefieldReport):
    dist = report.strategy_distribution
    if not dist:
        return

    max_count = max(dist.values()) if dist else 1
    table = Table.grid(padding=(0, 2))
    table.add_column(width=18, style="bold")
    table.add_column(width=5, justify="right")
    table.add_column(width=45)

    for strategy, count in sorted(dist.items(), key=lambda x: -x[1]):
        color = STRATEGY_COLORS.get(strategy, "white")
        bar_width = int(count / max_count * 40) if max_count > 0 else 0
        bar = "█" * bar_width
        table.add_row(
            f"[{color}]{strategy}[/]",
            str(count),
            f"[{color}]{bar}[/]",
        )

    console.print(
        Panel(table, title="[bold]STRATEGY DISTRIBUTION[/]", border_style="green", padding=(1, 2))
    )


# ─── Participants Table ─────────────────────────────────────────────────────

def _render_participants_table(report: BattlefieldReport):
    table = Table(
        title="PARTICIPANTS  (by volume)",
        border_style="blue",
        header_style="bold bright_white",
        show_lines=False,
        padding=(0, 1),
    )

    table.add_column("#", style="dim", width=4, justify="right")
    table.add_column("Address", width=15)
    table.add_column("Volume", justify="right", width=14)
    table.add_column("Trades", justify="right", width=8)
    table.add_column("Maker%", justify="right", width=8)
    table.add_column("Strategy", width=16)
    table.add_column("Speed", width=18)

    total_vol = report.total_volume or 1

    for i, p in enumerate(report.participants[:25], 1):
        color = STRATEGY_COLORS.get(p.strategy, "white")
        speed_color = SPEED_COLORS.get(p.speed_class, "white")
        addr = p.address[:6] + ".." + p.address[-4:]
        vol_pct = p.total_volume / total_vol * 100

        table.add_row(
            str(i),
            f"[bold]{addr}[/]",
            f"${p.total_volume:,.2f}",
            str(p.total_trades),
            f"{p.maker_pct:.0f}%",
            f"[{color}]{p.strategy}[/]",
            f"[{speed_color}]{p.speed_class}[/]",
        )

    if len(report.participants) > 25:
        table.add_row(
            "", f"[dim]... +{len(report.participants) - 25} more[/]",
            "", "", "", "", "",
        )

    console.print(table)


# ─── Detailed Profiles ──────────────────────────────────────────────────────

def _render_detailed_profiles(report: BattlefieldReport):
    panels = []
    total_vol = report.total_volume or 1

    for i, p in enumerate(report.participants[:10], 1):
        color = STRATEGY_COLORS.get(p.strategy, "white")

        grid = Table.grid(padding=(0, 2))
        grid.add_column(style="dim", width=14)
        grid.add_column()

        grid.add_row("Strategy", f"[{color} bold]{p.strategy}[/]")
        grid.add_row("Detail", p.strategy_detail)
        grid.add_row("Speed", p.speed_class)
        grid.add_row(
            "Volume",
            f"${p.total_volume:,.2f}  ({p.total_volume / total_vol * 100:.1f}% of total)",
        )
        grid.add_row(
            "Trades",
            f"{p.total_trades}  (maker: {p.maker_trades}, taker: {p.taker_trades})",
        )
        grid.add_row("Avg size", f"${p.avg_trade_size:,.2f}")
        grid.add_row("Fees paid", f"${p.fees_paid:,.2f}")
        grid.add_row("Markets", f"{p.market_count} unique token IDs")

        if p.trade_sizes:
            sizes = sorted(p.trade_sizes)
            n = len(sizes)
            p10 = sizes[n // 10] if n >= 10 else sizes[0]
            p50 = sizes[n // 2]
            p90 = sizes[int(n * 0.9)] if n >= 10 else sizes[-1]
            grid.add_row(
                "Size dist",
                f"p10=${p10:.2f}  p50=${p50:.2f}  p90=${p90:.2f}",
            )

            _add_size_sparkline(grid, sizes)

        title = f"#{i}  {p.address}"
        panels.append(
            Panel(grid, title=f"[bold]{title}[/]", border_style=color, padding=(0, 2))
        )

    console.print(
        Panel(
            Group(*panels),
            title="[bold]DETAILED PROFILES  (top 10)[/]",
            border_style="bright_blue",
            padding=(1, 1),
        )
    )


def _add_size_sparkline(grid: Table, sizes: list):
    """Add a text-based sparkline of trade size distribution."""
    if len(sizes) < 3:
        return
    # Bucket into 10 bins
    mn, mx = sizes[0], sizes[-1]
    if mx <= mn:
        return
    bins = [0] * 10
    for s in sizes:
        idx = min(int((s - mn) / (mx - mn) * 10), 9)
        bins[idx] += 1

    max_bin = max(bins) or 1
    chars = " ▁▂▃▄▅▆▇█"
    spark = ""
    for b in bins:
        level = int(b / max_bin * (len(chars) - 1))
        spark += chars[level]

    grid.add_row("", f"[dim]${mn:.0f} {spark} ${mx:.0f}[/]")


# ─── Competitive Landscape ──────────────────────────────────────────────────

def _render_competitive_landscape(report: BattlefieldReport):
    total_vol = report.total_volume or 1
    participants = report.participants
    dist = report.strategy_distribution

    mm_count = dist.get("MARKET MAKER", 0)
    sniper_count = dist.get("SNIPER BOT", 0)
    mm_vol = sum(p.total_volume for p in participants if p.strategy == "MARKET MAKER")
    sniper_vol = sum(p.total_volume for p in participants if p.strategy == "SNIPER BOT")

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold", width=20)
    grid.add_column()

    grid.add_row(
        "[green]Market Makers[/]",
        f"{mm_count} addresses  |  ${mm_vol:,.2f}  ({mm_vol / total_vol * 100:.0f}%)",
    )
    grid.add_row(
        "[red]Snipers[/]",
        f"{sniper_count} addresses  |  ${sniper_vol:,.2f}  ({sniper_vol / total_vol * 100:.0f}%)",
    )
    grid.add_row(
        "[dim]Others[/]",
        f"{len(participants) - mm_count - sniper_count} addresses",
    )

    # Dominant MM
    mm_participants = [p for p in participants if p.strategy == "MARKET MAKER"]
    if mm_participants:
        top_mm = mm_participants[0]
        grid.add_row("", "")
        grid.add_row(
            "Dominant MM",
            f"{top_mm.address[:10]}..  ({top_mm.total_volume / max(mm_vol, 1) * 100:.0f}% of MM vol)",
        )

    grid.add_row("", "")
    grid.add_row("[bold bright_white]EDGE ASSESSMENT[/]", "")

    density = "thin" if mm_count <= 1 else "competitive"
    grid.add_row(
        "",
        f"{mm_count} market maker(s) providing liquidity — [bold]{density}[/] environment",
    )
    grid.add_row(
        "",
        f"{sniper_count} sniper bot(s) competing for taker flow",
    )

    if report.total_trades > 0 and report.markets_analyzed > 0:
        avg_per_market = report.total_trades / report.markets_analyzed
        grid.add_row("", f"~{avg_per_market:.0f} trades per 5m market on average")

    console.print(
        Panel(
            grid,
            title="[bold]COMPETITIVE LANDSCAPE[/]",
            border_style="yellow",
            padding=(1, 2),
        )
    )


# ─── Requote Latency Dashboard ──────────────────────────────────────────────

def _render_requote_dashboard(report: RequoteReport):
    if report.error and not report.price_changes_total:
        console.print(
            Panel(
                f"[red]{report.error}[/]",
                title="[bold]REQUOTE LATENCY[/]",
                border_style="red",
                padding=(1, 2),
            )
        )
        return

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold", width=24)
    grid.add_column()

    grid.add_row("Market", report.market_slug or "N/A")
    grid.add_row("Capture duration", f"{report.duration_seconds:.0f}s")
    grid.add_row(
        "BTC price range",
        f"${report.btc_price_start:,.0f} -> ${report.btc_price_end:,.0f}",
    )
    grid.add_row("BTC trades captured", f"{report.btc_trades_total:,}")
    grid.add_row("", "")

    # Price change stats
    grid.add_row("[bold cyan]ORDERBOOK UPDATES[/]", "")
    grid.add_row(
        "  price_change events",
        f"{report.price_changes_total:,}",
    )
    grid.add_row(
        "  avg / sec",
        f"{report.price_changes_per_sec_avg:.1f}",
    )
    grid.add_row(
        "  peak / sec",
        f"{report.price_changes_per_sec_peak:.0f}",
    )

    grid.add_row("", "")
    grid.add_row("[bold yellow]REQUOTE LATENCY[/]", f"(threshold: ${report.btc_move_threshold:.1f})")
    grid.add_row(
        f"  BTC move events (>=${report.btc_move_threshold:.0f}$)",
        str(report.btc_move_events),
    )

    if report.requote_latencies_ms:
        grid.add_row("  p50 latency", f"{report.latency_p50_ms:.1f} ms")
        grid.add_row("  p90 latency", f"{report.latency_p90_ms:.1f} ms")
        grid.add_row("  p99 latency", f"{report.latency_p99_ms:.1f} ms")

        grid.add_row("", "")
        _add_latency_histogram(grid, report.requote_latencies_ms)
    else:
        grid.add_row(
            "",
            "[dim]No BTC moves >= threshold during capture — try lower --btc-threshold or longer --live-secs[/]",
        )

    if report.error:
        grid.add_row("", "")
        grid.add_row("[red]Warning[/]", f"[red]{report.error}[/]")

    # Book depth summary
    if report.book_depth_snapshots:
        bid_depths = [s["bid_levels"] for s in report.book_depth_snapshots]
        ask_depths = [s["ask_levels"] for s in report.book_depth_snapshots]
        grid.add_row("", "")
        grid.add_row("[bold]BOOK DEPTH[/]", "")
        if bid_depths:
            grid.add_row(
                "  Bid levels",
                f"avg {sum(bid_depths)/len(bid_depths):.0f}  |  max {max(bid_depths)}",
            )
        if ask_depths:
            grid.add_row(
                "  Ask levels",
                f"avg {sum(ask_depths)/len(ask_depths):.0f}  |  max {max(ask_depths)}",
            )

    console.print(
        Panel(
            grid,
            title="[bold]REQUOTE LATENCY DASHBOARD[/]",
            border_style="magenta",
            padding=(1, 2),
        )
    )


def _add_latency_histogram(grid: Table, latencies: list):
    """Render a horizontal histogram of requote latencies."""
    if not latencies:
        return

    # Define buckets: <50ms, <100ms, <250ms, <500ms, <1000ms, >=1000ms
    buckets = [
        ("<50ms", 0, 50),
        ("<100ms", 50, 100),
        ("<250ms", 100, 250),
        ("<500ms", 250, 500),
        ("<1s", 500, 1000),
        (">=1s", 1000, float("inf")),
    ]

    counts = []
    for label, lo, hi in buckets:
        c = sum(1 for l in latencies if lo <= l < hi)
        counts.append((label, c))

    max_c = max(c for _, c in counts) if counts else 1

    grid.add_row("[dim]LATENCY HISTOGRAM[/]", "")
    for label, count in counts:
        bar_len = int(count / max(max_c, 1) * 30)
        bar = "█" * bar_len
        color = "green" if "50" in label else "yellow" if "100" in label or "250" in label else "red"
        grid.add_row(
            f"  [dim]{label:>8}[/]",
            f"[{color}]{bar}[/] {count}",
        )
