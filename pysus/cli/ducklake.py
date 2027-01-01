"""Typer CLI for the DuckLake data source.

Commands
--------
pysus ducklake list      List all DuckLake datasets
pysus ducklake search    Search datasets
pysus ducklake show      Show dataset details
pysus ducklake download  Download files
"""

from __future__ import annotations

import typer

app = typer.Typer(help="DuckLake S3-based dataset catalog")


def _get_ducklake():
    """Create and return a DuckLake client."""
    from pysus.api.ducklake.client import DuckLake

    return DuckLake()


def _list_datasets(dl) -> list:
    """Async helper to list DuckLake datasets."""
    from pysus.api.client import _run_sync

    async def _fetch():
        await dl.connect()
        try:
            return await dl.datasets()
        finally:
            await dl.close(update_catalog=False)

    return _run_sync(_fetch())


@app.command("list")
def list_datasets():
    """List all available DuckLake datasets."""
    dl = _get_ducklake()
    datasets = _list_datasets(dl)

    if not datasets:
        typer.echo("No DuckLake datasets available.")
        return

    name_w = max(len(d.name) for d in datasets)
    header = f"  {'Slug':<{name_w}}  Description"
    sep = "  " + "-" * (len(header) - 2)

    typer.echo(sep)
    typer.echo(header)
    typer.echo(sep)
    for ds in datasets:
        typer.echo(f"  {ds.name:<{name_w}}  {ds.long_name}")
    typer.echo(sep)
    typer.echo(f"\n  Total: {len(datasets)} datasets")


@app.command()
def search(
    query: str = typer.Argument(..., help="Search query"),  # noqa: B008
):
    """Search DuckLake datasets by name."""
    dl = _get_ducklake()
    datasets = _list_datasets(dl)
    query_lower = query.lower()
    matches = [
        d
        for d in datasets
        if query_lower in d.name.lower() or query_lower in d.long_name.lower()
    ]

    if not matches:
        typer.echo(f"No DuckLake datasets match '{query}'.")
        raise typer.Exit(code=1)

    name_w = max(len(d.name) for d in matches)
    header = f"  {'Slug':<{name_w}}  Description"
    sep = "  " + "-" * (len(header) - 2)

    typer.echo(sep)
    typer.echo(header)
    typer.echo(sep)
    for ds in matches:
        typer.echo(f"  {ds.name:<{name_w}}  {ds.long_name}")
    typer.echo(sep)
    typer.echo(f"\n  Found: {len(matches)} dataset(s)")


@app.command()
def show(
    slug: str = typer.Argument(..., help="Dataset slug"),  # noqa: B008
):
    """Show details for a DuckLake dataset."""
    dl = _get_ducklake()
    datasets = _list_datasets(dl)
    target = None
    for ds in datasets:
        if ds.name.lower() == slug.lower():
            target = ds
            break

    if target is None:
        typer.echo(f"Dataset '{slug}' not found.")
        raise typer.Exit(code=1)

    typer.echo(f"Dataset: {target.name}")
    typer.echo(f"Name: {target.long_name}")
    typer.echo(f"Description: {target.description}")


def _destinations(files, out_dir):
    """Give each file its own path inside *out_dir*.

    Files keep their name.  Files that share one, such as the FTP and the
    DadosGov ``ZIKABR25.parquet``, go to their catalog folders instead, so
    that none overwrites another.
    """
    from collections import Counter
    from pathlib import PurePosixPath

    paths = [PurePosixPath(str(f.path).replace("\\", "/")) for f in files]
    # Some filesystems do not tell upper from lower case.
    names = Counter(p.name.lower() for p in paths)
    return [
        out_dir / (p.name if names[p.name.lower()] == 1 else p) for p in paths
    ]


@app.command()
def download(
    slug: str = typer.Argument(..., help="Dataset slug"),  # noqa: B008
    group: str = typer.Option(None, help="Group filter"),  # noqa: B008
    state: str = typer.Option(None, help="State filter"),  # noqa: B008
    year: int = typer.Option(None, help="Year filter"),  # noqa: B008
    output: str = typer.Option(  # noqa: B008
        None, "-o", "--output", help="Output directory"
    ),
):
    """Download files from a DuckLake dataset."""
    import os
    import pathlib
    from uuid import uuid4

    from pysus import CACHEPATH
    from pysus.api.client import _drop_national_copies, _run_sync

    out_dir = pathlib.Path(output) if output else CACHEPATH / "downloads"
    out_dir.mkdir(parents=True, exist_ok=True)

    dl = _get_ducklake()
    datasets = _list_datasets(dl)
    target = None
    for ds in datasets:
        if ds.name.lower() == slug.lower():
            target = ds
            break

    if target is None:
        typer.echo(f"Dataset '{slug}' not found.")
        raise typer.Exit(code=1)

    async def _do_download():
        files = await target.query(group=group, state=state, year=year)
        files = _drop_national_copies(target.name, files, state)
        if not files:
            typer.echo("No files match the given filters.")
            raise typer.Exit(code=0)

        typer.echo(f"Downloading {len(files)} file(s) to {out_dir}...")
        for f, dest in zip(files, _destinations(files, out_dir)):
            typer.echo(f"  {f.path} -> {dest.relative_to(out_dir)}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            # A failed download must not touch a file that is already there.
            tmp = dest.with_name(f".{uuid4().hex}.tmp")
            try:
                await dl.download(f, tmp)
                os.replace(tmp, dest)
            finally:
                tmp.unlink(missing_ok=True)

        typer.echo(f"\nDone. Files saved to {out_dir}")

    _run_sync(_do_download())
